use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};

use arrow_array::{
    Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::NaiveDate;
use parquet::arrow::ArrowWriter;
use qsuite_core::{
    Board, Decimal, FeeType, MinuteBar, SecurityId, SecurityInfo, SecurityType, SettlementCycle,
    TradeDate, TradingCalendar, parse_decimal_exact,
};
use qsuite_store::{DataStore, VerifyOptions, hash_and_size_file, write_minute_bar_parquet};

use crate::intraday::{
    IntradayFetchOptions, build_intraday_agg_daily, build_minute_bar, fetch_intraday_raw,
    parse_cryushio_parquet, parse_eastmoney_trends, parse_neigezhu_parquet,
};
use crate::{
    AuditLog, BaoStockMinuteBar, BaoStockSnapshot, BaoStockTransport, HttpClient, HttpConfig,
    HttpResponse, HttpTransport, IngestError, is_baostock_blacklisted,
};

fn dec(s: &str) -> Decimal {
    parse_decimal_exact(s).unwrap()
}

fn sec(s: &str) -> SecurityId {
    s.parse().unwrap()
}

fn date(y: i32, m: u8, d: u8) -> TradeDate {
    TradeDate::from_ymd(y, m, d).unwrap()
}

#[expect(clippy::too_many_arguments, reason = "Compact test bar constructor")]
fn make_bar(
    id: SecurityId,
    d: TradeDate,
    bar_time: i32,
    bar_mins: i32,
    o: &str,
    h: &str,
    l: &str,
    c: &str,
    vol: i64,
    amt: &str,
) -> MinuteBar {
    MinuteBar {
        security_id: id,
        trade_date: d,
        bar_time,
        bar_mins,
        open: dec(o),
        high: dec(h),
        low: dec(l),
        close: dec(c),
        volume: vol,
        amount: dec(amt),
    }
}

fn make_stock_info(id: SecurityId, list_date: TradeDate) -> SecurityInfo {
    SecurityInfo {
        security_id: id,
        security_type: SecurityType::Stock,
        exchange: id.exchange(),
        board: Board::Main,
        display_name: "TEST".into(),
        list_date,
        delist_date: None,
        tick_size: Some(dec("0.01")),
        min_order_qty: Some(100),
        order_qty_step: Some(100),
        settlement_cycle: Some(SettlementCycle::TPlus1),
        fee_type: Some(FeeType::Stock),
    }
}

fn ts_us(y: i32, m: u32, d: u32, hh: u32, mm: u32) -> i64 {
    NaiveDate::from_ymd_opt(y, m, d)
        .unwrap()
        .and_hms_opt(hh, mm, 0)
        .unwrap()
        .and_utc()
        .timestamp_micros()
}

fn write_neigezhu_fixture(path: &Path, d: TradeDate, include_0930: bool, count_am: u32) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("exchange", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Int64, false),
        Field::new("turnover", DataType::Float64, false),
    ]));
    let mut ts_vals = Vec::new();
    let mut opens = Vec::new();
    let mut highs = Vec::new();
    let mut lows = Vec::new();
    let mut closes = Vec::new();
    let mut vols = Vec::new();
    let mut amts = Vec::new();
    if include_0930 {
        ts_vals.push(ts_us(d.year(), d.month() as u32, d.day() as u32, 9, 30));
        opens.push(10.0);
        highs.push(10.0);
        lows.push(10.0);
        closes.push(10.0);
        vols.push(5_000_i64);
        amts.push(50_000.0);
    }
    for i in 0..count_am {
        let total_min = 31 + i;
        let hh = 9 + total_min / 60;
        let mm = total_min % 60;
        ts_vals.push(ts_us(d.year(), d.month() as u32, d.day() as u32, hh, mm));
        if i % 2 == 0 {
            opens.push(10.0);
            highs.push(10.2);
            lows.push(9.9);
            closes.push(10.1);
            vols.push(1_000_i64);
            amts.push(10_100.0);
        } else {
            opens.push(10.1);
            highs.push(10.15);
            lows.push(9.95);
            closes.push(10.0);
            vols.push(1_500_i64);
            amts.push(15_000.0);
        }
    }
    let n = ts_vals.len();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["600000"; n])),
            Arc::new(StringArray::from(vec!["SH"; n])),
            Arc::new(TimestampMicrosecondArray::from(ts_vals)),
            Arc::new(Float64Array::from(opens)),
            Arc::new(Float64Array::from(highs)),
            Arc::new(Float64Array::from(lows)),
            Arc::new(Float64Array::from(closes)),
            Arc::new(Int64Array::from(vols)),
            Arc::new(Float64Array::from(amts)),
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    std::fs::read(path).unwrap()
}

fn write_cryushio_fixture(path: &Path, rows: &[(&str, &str, TradeDate, u32, u32, f64)]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("stock_code", DataType::Utf8, false),
        Field::new("exchange", DataType::Utf8, false),
        Field::new("date", DataType::Date32, false),
        Field::new(
            "datetime",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Date32Array::from(
                rows.iter()
                    .map(|r| r.2.days_since_epoch())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                rows.iter()
                    .map(|r| ts_us(r.2.year(), r.2.month() as u32, r.2.day() as u32, r.3, r.4))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.5).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.5).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.5).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.5).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(vec![1000.0; rows.len()])),
            Arc::new(Float64Array::from(vec![10500.0; rows.len()])),
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    std::fs::read(path).unwrap()
}

struct MockHttp {
    routes: Mutex<BTreeMap<String, Vec<u8>>>,
    calls: Mutex<Vec<String>>,
}

impl HttpTransport for MockHttp {
    fn get(&self, url: &str, _headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        self.calls.lock().unwrap().push(url.to_owned());
        if let Some(body) = self.routes.lock().unwrap().get(url).cloned() {
            Ok(HttpResponse {
                url: url.to_owned(),
                status: 200,
                body,
            })
        } else {
            Ok(HttpResponse {
                url: url.to_owned(),
                status: 404,
                body: Vec::new(),
            })
        }
    }
}

struct MockBao {
    rows: Vec<BaoStockMinuteBar>,
}

impl BaoStockTransport for MockBao {
    fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        Ok(BaoStockSnapshot {
            query_date: date,
            update_date: None,
            codes: BTreeSet::new(),
        })
    }

    fn query_5m_k(
        &mut self,
        code: SecurityId,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Vec<BaoStockMinuteBar>, IngestError> {
        Ok(self
            .rows
            .iter()
            .filter(|r| r.security_id == code && r.trade_date >= start && r.trade_date <= end)
            .cloned()
            .collect())
    }
}

#[test]
fn parse_eastmoney_trends_handles_open_zero_and_lots_to_shares() {
    let id = sec("600000.SH");
    let payload = br#"{
        "data": {
            "trends": [
                "2026-12-18 09:30,0.00,10.31,10.31,10.31,1893,1951683.00,10.310",
                "2026-12-18 09:31,10.31,10.35,10.36,10.30,200,206800.00,10.320"
            ]
        }
    }"#;
    let bars = parse_eastmoney_trends(id, payload).unwrap();
    assert_eq!(bars.len(), 2);
    assert_eq!(bars[0].bar_time, 930);
    assert_eq!(bars[0].open, dec("10.31"));
    assert_eq!(bars[0].volume, 189_300);
    assert_eq!(bars[1].bar_time, 931);
    assert_eq!(bars[1].volume, 20_000);
}

#[test]
fn neigezhu_and_cryushio_parsers_enforce_handoff_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let nz_path = dir.path().join("600000.parquet");
    let nz_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("exchange", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("open", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("close", DataType::Float64, true),
        Field::new("volume", DataType::Int64, true),
        Field::new("turnover", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&nz_schema),
        vec![
            Arc::new(StringArray::from(vec!["600000", "600000"])),
            Arc::new(StringArray::from(vec!["SH", "SH"])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                ts_us(2026, 8, 6, 9, 31),
                ts_us(2026, 8, 7, 9, 31),
            ])),
            Arc::new(Float64Array::from(vec![10.0, 10.5])),
            Arc::new(Float64Array::from(vec![10.1, 10.6])),
            Arc::new(Float64Array::from(vec![9.9, 10.4])),
            Arc::new(Float64Array::from(vec![10.05, 10.55])),
            Arc::new(Int64Array::from(vec![1000, 2000])),
            Arc::new(Float64Array::from(vec![10050.0, 21100.0])),
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(File::create(&nz_path).unwrap(), nz_schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    let parsed = parse_neigezhu_parquet(&nz_path, sec("600000.SH"), date(2026, 8, 10)).unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].trade_date, date(2026, 8, 6));

    let cy_path = dir.path().join("part-0.parquet");
    write_cryushio_fixture(
        &cy_path,
        &[
            ("600000", "SH", date(2026, 8, 6), 9, 31, 10.0),
            ("600000", "SH", date(2026, 8, 7), 9, 31, 10.5),
            ("833874", "BJ", date(2026, 8, 7), 9, 31, 5.0),
        ],
    );
    let mut eligible = BTreeSet::new();
    eligible.insert(sec("600000.SH"));
    let cy_parsed =
        parse_cryushio_parquet(&cy_path, &eligible, date(2026, 8, 1), date(2026, 8, 10)).unwrap();
    assert_eq!(cy_parsed.len(), 1);
    assert_eq!(cy_parsed[0].trade_date, date(2026, 8, 7));
}

#[test]
fn fetch_and_two_stage_build_respect_source_priority_and_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store.ensure_layout().unwrap();
    let d_nz = date(2026, 8, 6);
    let d_cy = date(2026, 8, 7);
    let d_em = date(2026, 8, 10);
    let d_bs = date(2026, 8, 11);
    let cal = TradingCalendar::new(vec![
        qsuite_core::CALENDAR_START_DATE,
        d_nz,
        d_cy,
        d_em,
        d_bs,
    ])
    .unwrap();
    let id = sec("600000.SH");
    store.publish_trading_calendar(&cal).unwrap();
    store
        .publish_security_info(&[make_stock_info(id, date(2000, 1, 1))])
        .unwrap();

    // Prepare mock raw payloads.
    let tmp = tempfile::tempdir().unwrap();
    let nz_bytes = write_neigezhu_fixture(&tmp.path().join("nz.parquet"), d_nz, true, 35);
    let cy_file = tmp.path().join("cy.parquet");
    let cy_bytes = write_cryushio_fixture(
        &cy_file,
        &[
            ("600000", "SH", d_cy, 9, 31, 10.50),
            ("600000", "SH", d_cy, 9, 32, 10.60),
        ],
    );
    let (cy_len, cy_sha) = hash_and_size_file(&cy_file).unwrap();
    let state_json = br#"{"bars_1m":{"watermark":"2026-08-07"}}"#.to_vec();
    let mf_json = serde_json::json!({
        "files": [{
            "path": "bars_1m/year=2026/month=08/part-0.parquet",
            "bytes": cy_len,
            "sha256": cy_sha,
        }]
    })
    .to_string()
    .into_bytes();
    let em_json =
        br#"{"data":{"trends":["2026-08-10 09:31,11.00,11.10,11.20,10.90,300,333000.00,11.10"]}}"#
            .to_vec();

    let base = "https://mock.hf.test";
    let mut routes = BTreeMap::new();
    routes.insert(
        format!("{base}/datasets/neigezhu/china-a-share-1min-ohlcv/resolve/main/data/stock_1m/SH/600000.parquet"),
        nz_bytes,
    );
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/raw/main/state.json"),
        state_json,
    );
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/raw/main/manifest.json"),
        mf_json,
    );
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/resolve/main/base/bars_1m/year=2026/month=08/part-0.parquet"),
        cy_bytes,
    );
    routes.insert(
        "https://push2his.eastmoney.com/api/qt/stock/trends2/get?secid=1.600000&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56,f57,f58&ndays=5&iscr=0".into(),
        em_json,
    );
    let http = HttpClient::with_transport(
        HttpConfig::default(),
        Arc::new(MockHttp {
            routes: Mutex::new(routes),
            calls: Mutex::new(Vec::new()),
        }),
    );
    let bao_rows = vec![BaoStockMinuteBar {
        security_id: id,
        trade_date: d_bs,
        bar_time: 935,
        open: dec("12.00"),
        high: dec("12.10"),
        low: dec("11.90"),
        close: dec("12.05"),
        volume: 10_000,
        amount: dec("120500"),
    }];
    let opts = IntradayFetchOptions {
        hf_endpoint: base.to_owned(),
        ..Default::default()
    };
    let factory_calls = std::cell::Cell::new(0usize);
    let mut bao_factory = || -> Result<Box<dyn BaoStockTransport>, IngestError> {
        factory_calls.set(factory_calls.get() + 1);
        Ok(Box::new(MockBao {
            rows: bao_rows.clone(),
        }))
    };
    let r1 = fetch_intraday_raw(
        &http,
        &mut bao_factory,
        &store.raw_dir(),
        &cal,
        &[make_stock_info(id, date(2000, 1, 1))],
        d_bs,
        &opts,
        |_| {},
    )
    .unwrap();
    assert_eq!(factory_calls.get(), 1);
    assert_eq!(r1.neigezhu_fetched, 1);
    assert_eq!(r1.cryushio_fetched, 1);
    assert_eq!(r1.eastmoney_days_fetched, 1);
    assert_eq!(r1.baostock_days_fetched, 1);

    // Re-running without force skips all cached raw assets and never connects to BaoStock.
    let r2 = fetch_intraday_raw(
        &http,
        &mut bao_factory,
        &store.raw_dir(),
        &cal,
        &[make_stock_info(id, date(2000, 1, 1))],
        d_bs,
        &opts,
        |_| {},
    )
    .unwrap();
    assert_eq!(factory_calls.get(), 1);
    assert_eq!(r2.neigezhu_fetched, 0);
    assert_eq!(r2.neigezhu_skipped, 1);
    assert_eq!(r2.cryushio_fetched, 0);
    assert_eq!(r2.cryushio_skipped, 1);

    // Local 1m override takes precedence over neigezhu_1m.
    let mut audit = AuditLog::create(&store.logs_dir(), "test").unwrap();
    // Building intraday_agg_daily before minute_bar must fail clearly.
    assert!(build_intraday_agg_daily(&store, d_bs, false, &mut audit).is_err());

    let local_1m = tmp.path().join("local_1m");
    std::fs::create_dir_all(local_1m.join("2026")).unwrap();
    let override_bars = vec![make_bar(
        id, d_nz, 931, 1, "99.00", "99.50", "98.50", "99.20", 1_000, "99200",
    )];
    write_minute_bar_parquet(&local_1m.join("2026/2026-08-06.parquet"), &override_bars).unwrap();
    let opts_override = IntradayFetchOptions {
        local_1m_dir: Some(local_1m),
        ..opts.clone()
    };
    let mb_ov = build_minute_bar(&store, &opts_override, d_bs, true, &mut audit).unwrap();
    assert_eq!(mb_ov.partitions_written, 1);
    let rows_ov = store.read_minute_bar_month(2026, 8).unwrap();
    let d_nz_rows: Vec<_> = rows_ov.iter().filter(|b| b.trade_date == d_nz).collect();
    assert_eq!(d_nz_rows.len(), 1);
    assert_eq!(d_nz_rows[0].open, dec("99.00"));

    // Rebuild without override -> picks neigezhu_1m (36 bars), cryushio_1m (2), eastmoney_1m (1), baostock_5m (1).
    let mb = build_minute_bar(&store, &opts, d_bs, true, &mut audit).unwrap();
    assert_eq!(mb.total_rows, 40);
    store
        .verify_minute_bar(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
    let rows = store.read_minute_bar_month(2026, 8).unwrap();
    let mins_for = |d| rows.iter().find(|b| b.trade_date == d).unwrap().bar_mins;
    assert_eq!(mins_for(d_nz), 1);
    assert_eq!(mins_for(d_cy), 1);
    assert_eq!(mins_for(d_em), 1);
    assert_eq!(mins_for(d_bs), 5);

    let agg = build_intraday_agg_daily(&store, d_bs, false, &mut audit).unwrap();
    assert_eq!(agg.years_written, 1);
    assert_eq!(agg.total_rows, 1); // only d_nz has >= 30 1m bars
    store
        .verify_intraday_agg_daily(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
}

#[test]
fn fetch_intraday_raw_skips_baostock_when_covered_and_aborts_on_blacklist() {
    let tmp = tempfile::tempdir().unwrap();
    let raw_dir = tmp.path().join("raw");
    let d_cy = date(2026, 8, 7);
    let d_gap = date(2026, 8, 10);
    let cal = TradingCalendar::new(vec![date(1990, 12, 19), d_cy, d_gap]).unwrap();
    let s1 = sec("600000.SH");
    let s2 = sec("600001.SH");
    let securities = vec![
        make_stock_info(s1, date(2000, 1, 1)),
        make_stock_info(s2, date(2000, 1, 1)),
    ];
    let base = "https://hf.test";
    let mut routes = BTreeMap::new();
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/raw/main/state.json"),
        br#"{"bars_1m":{"watermark":"2026-08-07"}}"#.to_vec(),
    );
    let http = HttpClient::with_transport(
        HttpConfig::default(),
        Arc::new(MockHttp {
            routes: Mutex::new(routes),
            calls: Mutex::new(Vec::new()),
        }),
    );
    let opts = IntradayFetchOptions {
        hf_endpoint: base.to_owned(),
        ..Default::default()
    };

    // When cutoff == cryushio watermark, no fallback dates exist -> 0 factory calls.
    let factory_calls = std::cell::Cell::new(0usize);
    fetch_intraday_raw(
        &http,
        &mut || {
            factory_calls.set(factory_calls.get() + 1);
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "should not connect".into(),
            })
        },
        &raw_dir,
        &cal,
        &securities,
        d_cy,
        &opts,
        |_| {},
    )
    .unwrap();
    assert_eq!(factory_calls.get(), 0);

    // When a fallback date exists and BaoStock returns 10001011, abort on the first stock.
    struct BlacklistBao {
        queries: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl BaoStockTransport for BlacklistBao {
        fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
            Ok(BaoStockSnapshot {
                query_date: date,
                update_date: None,
                codes: BTreeSet::new(),
            })
        }
        fn query_5m_k(
            &mut self,
            _code: SecurityId,
            _start: TradeDate,
            _end: TradeDate,
        ) -> Result<Vec<BaoStockMinuteBar>, IngestError> {
            self.queries
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "BaoStock 10001011: 用户被列入黑名单".into(),
            })
        }
    }
    let queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let q_clone = Arc::clone(&queries);
    let err = fetch_intraday_raw(
        &http,
        &mut || {
            Ok(Box::new(BlacklistBao {
                queries: Arc::clone(&q_clone),
            }))
        },
        &raw_dir,
        &cal,
        &securities,
        d_gap,
        &opts,
        |_| {},
    )
    .unwrap_err();
    assert!(is_baostock_blacklisted(&err));
    assert_eq!(queries.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn intraday_source_helpers_timestamp_variants_and_local_per_stock_override() {
    use super::sources::{
        IntradaySource, decimal_from_f64_price, extract_timestamp_parts, i64_from_f64_vol,
        read_local_override_for_month, verify_local_file, write_atomic_with_meta,
    };
    use arrow_array::{TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray};

    assert_eq!(IntradaySource::Local1m.as_str(), "local_1m");
    assert_eq!(IntradaySource::Neigezhu1m.as_str(), "neigezhu_1m");
    assert_eq!(IntradaySource::Cryushio1m.as_str(), "cryushio_1m");
    assert_eq!(IntradaySource::Eastmoney1m.as_str(), "eastmoney_1m");
    assert_eq!(IntradaySource::Local5m.as_str(), "local_5m");
    assert_eq!(IntradaySource::Baostock5m.as_str(), "baostock_5m");
    assert_eq!(IntradaySource::Local1m.bar_mins(), 1);
    assert_eq!(IntradaySource::Local5m.bar_mins(), 5);
    assert_eq!(IntradaySource::Baostock5m.bar_mins(), 5);

    assert!(decimal_from_f64_price(f64::NAN, "t").is_err());
    assert!(decimal_from_f64_price(f64::INFINITY, "t").is_err());
    assert!(i64_from_f64_vol(f64::NAN, "t").is_err());

    let ms = TimestampMillisecondArray::from(vec![ts_us(2026, 8, 6, 9, 31) / 1_000]);
    let ns = TimestampNanosecondArray::from(vec![ts_us(2026, 8, 6, 9, 31) * 1_000]);
    let s = TimestampSecondArray::from(vec![ts_us(2026, 8, 6, 9, 31) / 1_000_000]);
    let bad = StringArray::from(vec!["nope"]);
    assert_eq!(extract_timestamp_parts(&ms, 0, "t").unwrap().1, 931);
    assert_eq!(extract_timestamp_parts(&ns, 0, "t").unwrap().1, 931);
    assert_eq!(extract_timestamp_parts(&s, 0, "t").unwrap().1, 931);
    assert!(extract_timestamp_parts(&bad, 0, "t").is_err());

    let tmp = tempfile::tempdir().unwrap();
    let p = tmp.path().join("asset.bin");
    assert!(!verify_local_file(&p, None));
    std::fs::write(&p, b"abc").unwrap();
    assert!(!verify_local_file(&p, None)); // missing sidecar
    assert!(write_atomic_with_meta(&p, "https://x/a", b"abc", Some("deadbeef")).is_err());
    write_atomic_with_meta(&p, "https://x/a", b"abc", None).unwrap();
    assert!(verify_local_file(&p, None));
    assert!(!verify_local_file(&p, Some("deadbeef")));

    // Per-stock {SH,SZ}/{code}.parquet local override layout.
    let ov_dir = tmp.path().join("ov");
    std::fs::create_dir_all(ov_dir.join("SH")).unwrap();
    let id = sec("600000.SH");
    let d1 = date(2026, 8, 6);
    let bars = vec![make_bar(
        id, d1, 931, 1, "10.0", "10.1", "9.9", "10.0", 100, "1000",
    )];
    write_minute_bar_parquet(&ov_dir.join("SH/600000.parquet"), &bars).unwrap();
    std::fs::write(ov_dir.join("SH/ignore.txt"), b"x").unwrap();
    std::fs::write(ov_dir.join("SH/badcode.parquet"), b"x").unwrap();
    let eligible = BTreeSet::from([id]);
    let loaded = read_local_override_for_month(&ov_dir, 1, 2026, 8, &eligible).unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].security_id, id);
    let empty_eligible = BTreeSet::new();
    assert!(
        read_local_override_for_month(&ov_dir, 1, 2026, 8, &empty_eligible)
            .unwrap()
            .is_empty()
    );

    // parse_eastmoney_trends edge cases (malformed JSON, missing trends, short row, non-regular, clamping).
    assert!(parse_eastmoney_trends(id, b"not-json").is_err());
    assert!(
        parse_eastmoney_trends(id, br#"{"data":{}}"#)
            .unwrap()
            .is_empty()
    );
    let em_edge = br#"{"data":{"trends":[
        "short,row",
        "2026-08-06 09:25,10.0,10.0,10.0,10.0,10,100.0,10.0",
        "2026-08-06 09:31,0.0,0.0,0.0,0.0,10,100.0,0.0",
        "2026-08-06 09:32,10.0,10.5,10.2,10.3,5,5000.0,10.2"
    ]}}"#;
    let edge_bars = parse_eastmoney_trends(id, em_edge).unwrap();
    assert_eq!(edge_bars.len(), 1);
    assert_eq!(edge_bars[0].high, dec("10.5"));
    assert_eq!(edge_bars[0].low, dec("10.0"));

    // CryUshio manifest unknown path skipped and size mismatch fails clearly.
    let base = "https://hf.err";
    let mut routes = BTreeMap::new();
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/raw/main/state.json"),
        br#"{"bars_1m":{"watermark":"2026-08-07"}}"#.to_vec(),
    );
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/raw/main/manifest.json"),
        serde_json::json!({
            "files": [
                {"path": "other/file.parquet", "bytes": 1, "sha256": "aa"},
                {"path": "bars_1m/year=2026/month=08/part-0.parquet", "bytes": 999, "sha256": "bb"}
            ]
        })
        .to_string()
        .into_bytes(),
    );
    routes.insert(
        format!("{base}/datasets/CryUshio/ashare-market-base/resolve/main/base/bars_1m/year=2026/month=08/part-0.parquet"),
        b"short".to_vec(),
    );
    let http = HttpClient::with_transport(
        HttpConfig::default(),
        Arc::new(MockHttp {
            routes: Mutex::new(routes),
            calls: Mutex::new(Vec::new()),
        }),
    );
    let cal = TradingCalendar::new(vec![date(1990, 12, 19), date(2026, 8, 7)]).unwrap();
    let err = fetch_intraday_raw(
        &http,
        &mut || {
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "unexpected".into(),
            })
        },
        &tmp.path().join("raw_err"),
        &cal,
        &[make_stock_info(id, date(2000, 1, 1))],
        date(2026, 8, 7),
        &IntradayFetchOptions {
            hf_endpoint: base.to_owned(),
            ..Default::default()
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.to_string().contains("size mismatch"));
}

#[test]
fn build_minute_bar_streams_pure_neigezhu_months_and_reuses_history() {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path().join("market"));
    store.ensure_layout().unwrap();
    let d_2025 = date(2025, 6, 3);
    let d_2026 = date(2026, 8, 6);
    let d_2026_b = date(2026, 8, 7);
    let cal = TradingCalendar::new(vec![date(1990, 12, 19), d_2025, d_2026, d_2026_b]).unwrap();
    store.publish_trading_calendar(&cal).unwrap();
    let id = sec("600000.SH");
    store
        .publish_security_info(&[make_stock_info(id, date(2000, 1, 1))])
        .unwrap();

    // Write a neigezhu parquet covering 2025-06 (pure streaming month) and 2026-08.
    let nz_path = store
        .raw_dir()
        .join("intraday/neigezhu_1m/SH/600000.parquet");
    std::fs::create_dir_all(nz_path.parent().unwrap()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("open", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("close", DataType::Float64, true),
        Field::new("volume", DataType::Int64, true),
        Field::new("turnover", DataType::Float64, true),
    ]));
    let mut ts = Vec::new();
    let mut open = Vec::new();
    let mut high = Vec::new();
    let mut low = Vec::new();
    let mut close = Vec::new();
    let mut vol = Vec::new();
    let mut amt = Vec::new();
    for d in [d_2025, d_2026] {
        for m in 0..35_u32 {
            let tm = 9 * 60 + 31 + m;
            ts.push(ts_us(
                d.year(),
                u32::from(d.month()),
                u32::from(d.day()),
                tm / 60,
                tm % 60,
            ));
            let p = 10.0 + f64::from(m) * 0.01;
            open.push(p);
            high.push(p + 0.02);
            low.push(p - 0.02);
            close.push(p + 0.01);
            vol.push(1_000_i64);
            amt.push(p * 1_000.0);
        }
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMicrosecondArray::from(ts)),
            Arc::new(Float64Array::from(open)),
            Arc::new(Float64Array::from(high)),
            Arc::new(Float64Array::from(low)),
            Arc::new(Float64Array::from(close)),
            Arc::new(Int64Array::from(vol)),
            Arc::new(Float64Array::from(amt)),
        ],
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(File::create(&nz_path).unwrap(), schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();

    let mut audit = AuditLog::create(&store.logs_dir(), "build").unwrap();
    let opts = IntradayFetchOptions::default();
    let mb1 = build_minute_bar(&store, &opts, d_2026, false, &mut audit).unwrap();
    assert_eq!(mb1.partitions_written, 2);
    assert_eq!(mb1.partitions_reused, 0);

    // Incremental rebuild reuses 2025-06 partition.
    let mb2 = build_minute_bar(&store, &opts, d_2026, false, &mut audit).unwrap();
    assert_eq!(mb2.partitions_reused, 1);
    assert_eq!(mb2.partitions_written, 1);

    // Build intraday_agg_daily for 2025 and 2026, then incremental rebuild reuses 2025.
    let agg1 = build_intraday_agg_daily(&store, d_2026, false, &mut audit).unwrap();
    assert_eq!(agg1.years_written, 2);
    assert_eq!(agg1.years_reused, 0);
    let agg2 = build_intraday_agg_daily(&store, d_2026, false, &mut audit).unwrap();
    assert_eq!(agg2.years_reused, 1);
    assert_eq!(agg2.years_written, 1);

    // Local 5m override for 2026-08-07 exercises IntradaySource::Local5m resolution.
    let local_5m = tmp.path().join("local_5m");
    std::fs::create_dir_all(local_5m.join("2026")).unwrap();
    let bars_5m = vec![make_bar(
        id, d_2026_b, 935, 5, "11.0", "11.2", "10.9", "11.1", 5_000, "55500",
    )];
    write_minute_bar_parquet(&local_5m.join("2026/2026-08-07.parquet"), &bars_5m).unwrap();
    let opts_5m = IntradayFetchOptions {
        local_5m_dir: Some(local_5m),
        ..Default::default()
    };
    let mb_5m = build_minute_bar(&store, &opts_5m, d_2026_b, true, &mut audit).unwrap();
    assert!(mb_5m.partitions_written >= 2);
    let rows_08 = store.read_minute_bar_month(2026, 8).unwrap();
    let d_b_rows: Vec<_> = rows_08
        .iter()
        .filter(|b| b.trade_date == d_2026_b)
        .collect();
    assert_eq!(d_b_rows.len(), 1);
    assert_eq!(d_b_rows[0].bar_mins, 5);
}

#[test]
fn concurrent_neigezhu_fetch_reports_progress_skips_404_and_aborts_on_error() {
    use super::sources::download_atomic_with_meta;

    let tmp = tempfile::tempdir().unwrap();
    let base = "https://hf.concurrent";
    let s1 = sec("600000.SH");
    let s2 = sec("600001.SH");
    let s3 = sec("600002.SH");
    let s4 = sec("600003.SH");
    let securities = vec![
        make_stock_info(s1, date(2000, 1, 1)),
        make_stock_info(s2, date(2000, 1, 1)),
        make_stock_info(s3, date(2000, 1, 1)),
        make_stock_info(s4, date(2000, 1, 1)),
    ];
    let mut routes = BTreeMap::new();
    for s in [s1, s2, s4] {
        routes.insert(
            format!("{base}/datasets/neigezhu/china-a-share-1min-ohlcv/resolve/main/data/stock_1m/SH/{}.parquet", s.code()),
            b"parquet-stub".to_vec(),
        );
    }
    // s3 intentionally omitted -> 404 skipped.
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: std::time::Duration::ZERO,
            ..Default::default()
        },
        Arc::new(MockHttp {
            routes: Mutex::new(routes),
            calls: Mutex::new(Vec::new()),
        }),
    );
    let d_nz = date(2026, 8, 6);
    let cal = TradingCalendar::new(vec![date(1990, 12, 19), d_nz]).unwrap();
    let mut logs = Vec::new();
    let opts = IntradayFetchOptions {
        hf_endpoint: base.to_owned(),
        hf_concurrency: 4,
        ..Default::default()
    };
    let report = fetch_intraday_raw(
        &http,
        &mut || {
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "unexpected".into(),
            })
        },
        &tmp.path().join("raw_ok"),
        &cal,
        &securities,
        d_nz,
        &opts,
        |msg| logs.push(msg.to_owned()),
    )
    .unwrap();
    assert_eq!(report.neigezhu_fetched, 3);
    assert_eq!(report.neigezhu_skipped, 0);
    assert!(
        logs.iter()
            .any(|l| l.contains("neigezhu_1m start pending=4"))
    );
    assert!(logs.iter().any(|l| l.contains("600002.SH (404)")));
    assert!(logs.iter().any(|l| l.contains("[4/4] fetched=3 missing=1")));

    // download_atomic_with_meta rejects SHA-256 mismatch and removes temp file.
    let sha_target = tmp.path().join("sha_check.bin");
    let err = download_atomic_with_meta(
        &http,
        &format!("{base}/datasets/neigezhu/china-a-share-1min-ohlcv/resolve/main/data/stock_1m/SH/600000.parquet"),
        &sha_target,
        None,
        Some("deadbeef"),
        false,
        "cryushio_1m",
    )
    .unwrap_err();
    assert!(err.to_string().contains("SHA-256 mismatch"));
    assert!(!sha_target.exists());

    // Hard transport error aborts remaining workers and propagates the error.
    struct FailingHttp;
    impl HttpTransport for FailingHttp {
        fn get(&self, url: &str, _headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            Err(IngestError::Http {
                url: url.to_owned(),
                detail: "boom".into(),
            })
        }
    }
    let fail_http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: std::time::Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(FailingHttp),
    );
    let err = fetch_intraday_raw(
        &fail_http,
        &mut || {
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "unexpected".into(),
            })
        },
        &tmp.path().join("raw_fail"),
        &cal,
        &securities,
        d_nz,
        &opts,
        |_| {},
    )
    .unwrap_err();
    assert!(err.to_string().contains("boom"));
}
