use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use qsuite_core::{
    Board, CALENDAR_START_DATE, SecurityId, SecurityInfo, SettlementCycle, TradeDate,
    TradingCalendar,
};
use qsuite_store::DataStore;
use serde_json::{Value, json};

use super::{
    build_etf_nav, fetch_etf_nav_raw,
    sources::{page_path, parse_page, read_cached_nav},
};
use crate::{HttpClient, HttpConfig, HttpResponse, HttpTransport, IngestError, RawCache};

fn day(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn id() -> SecurityId {
    "510300.SH".parse().unwrap()
}

fn etf(list: TradeDate, delist: Option<TradeDate>) -> SecurityInfo {
    SecurityInfo::etf(id(), "ETF", list, delist, SettlementCycle::TPlus1).unwrap()
}

fn record(date: &str, unit: &str, acc: &str) -> Value {
    json!({"FSRQ": date, "DWJZ": unit, "LJJZ": acc})
}

fn page(total: usize, records: &[Value]) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "ErrCode": 0, "TotalCount": total, "Data": {"LSJZList": records}
    }))
    .unwrap()
}

#[test]
fn parses_exact_nav_and_skips_blank_or_nonpositive_unit_nav() {
    let body = page(
        6,
        &[
            record("2024-01-09", "1.2344999999999999", "2.4567000000000001"),
            record("2024-01-08", " 0.0010 ", " "),
            record("2024-01-05", "0.0000", "1"),
            record("2024-01-04", "-1", "1"),
            record("2024-01-03", "", "1"),
            json!({"FSRQ": "2024-01-02", "DWJZ": 0.1234, "LJJZ": null}),
        ],
    );
    let rows = parse_page(id(), 1, &body, "fixture").unwrap().rows;
    let values: Vec<_> = rows
        .iter()
        .map(|r| (r.trade_date, r.unit_nav, r.acc_nav))
        .collect();
    assert_eq!(
        values,
        [
            (
                day("2024-01-09"),
                "1.2345".parse().unwrap(),
                "2.4567".parse().unwrap()
            ),
            (
                day("2024-01-08"),
                "0.0010".parse().unwrap(),
                "0.0010".parse().unwrap()
            ),
            (
                day("2024-01-02"),
                "0.1234".parse().unwrap(),
                "0.1234".parse().unwrap()
            ),
        ]
    );
    assert!(
        parse_page(
            id(),
            1,
            br#"{"ErrCode":500,"TotalCount":0,"Data":null}"#,
            "fixture"
        )
        .is_err()
    );
    assert!(
        parse_page(
            id(),
            1,
            br#"{"ErrCode":0,"TotalCount":0,"Data":null}"#,
            "fixture"
        )
        .unwrap()
        .rows
        .is_empty()
    );
}

struct Responses(Mutex<Vec<(usize, Vec<u8>)>>);

impl HttpTransport for Responses {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let (expected, body) = self.0.lock().unwrap().remove(0);
        assert_eq!(
            url,
            format!(
                "https://api.fund.eastmoney.com/f10/lsjz?fundCode=510300&pageIndex={expected}&pageSize=20"
            )
        );
        assert!(headers.contains(&("Referer", "https://fundf10.eastmoney.com/")));
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body,
        })
    }
}

struct ChartResponses {
    pages: Responses,
    chart: Vec<u8>,
}

impl HttpTransport for ChartResponses {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        if url == "https://fund.eastmoney.com/pingzhongdata/510300.js" {
            return Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: self.chart.clone(),
            });
        }
        self.pages.get(url, headers)
    }
}

#[test]
fn bootstraps_both_chart_formats_after_matching_lsjz() {
    let first_day = day("2024-01-01").days_since_epoch();
    let dates: Vec<_> = (first_day..first_day + 41)
        .map(|n| TradeDate::from_days_since_epoch(n).unwrap())
        .collect();
    let timestamps: Vec<_> = dates
        .iter()
        .map(|date| i64::from(date.days_since_epoch()) * 86_400_000 - 28_800_000)
        .collect();
    let recent: Vec<_> = dates
        .iter()
        .rev()
        .take(20)
        .map(|date| record(&date.to_string(), "1.2345", "2.4567"))
        .collect();
    for income in [false, true] {
        let unit: Vec<_> = timestamps
            .iter()
            .map(|x| {
                if income {
                    json!([x, 1.2345])
                } else {
                    json!({"x": x, "y": 1.2345})
                }
            })
            .collect();
        let acc: Vec<_> = timestamps.iter().map(|x| json!([x, 2.4567])).collect();
        let (unit_name, acc_name) = if income {
            ("Data_millionCopiesIncome", "Data_sevenDaysYearIncome")
        } else {
            ("Data_netWorthTrend", "Data_ACWorthTrend")
        };
        let chart = format!(
            "var {unit_name} = {}; var {acc_name} = {};",
            json!(unit),
            json!(acc)
        );
        let transport = Arc::new(ChartResponses {
            pages: Responses(Mutex::new(vec![(1, page(41, &recent))])),
            chart: chart.into_bytes(),
        });
        let client = HttpClient::with_transport(HttpConfig::default(), transport);
        let tmp = tempfile::tempdir().unwrap();
        let store = DataStore::new(tmp.path());
        let cache = RawCache::new(store.raw_dir());
        let security = etf(dates[0], None);
        let securities = [security];
        fetch_etf_nav_raw(&client, &store, dates[40], false, Some(&securities)).unwrap();
        fetch_etf_nav_raw(&client, &store, dates[39], false, Some(&securities)).unwrap();
        let rows = read_cached_nav(&cache, id()).unwrap();
        assert_eq!(rows.len(), dates.len());
        assert_eq!(rows[0].trade_date, dates[0]);
        assert_eq!(rows[0].unit_nav, "1.2345".parse().unwrap());
        assert_eq!(rows[0].acc_nav, "2.4567".parse().unwrap());
    }
}

#[test]
fn refreshes_until_cached_overlap_without_losing_displaced_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let cache = RawCache::new(store.raw_dir());
    let active = etf(day("2024-01-01"), None);
    let ended = etf(active.list_date, Some(day("2024-02-01")));
    let cutoff = day("2024-02-01");
    let records: Vec<_> = (1..=22)
        .rev()
        .map(|d| record(&format!("2024-01-{d:02}"), "1.2345", "2.4567"))
        .collect();
    let first = page(21, &records[1..21]);
    let second = page(21, &records[21..]);
    let refresh = page(22, &records[..20]);
    let forced = page(1, &[records[0].clone()]);
    let transport = Arc::new(Responses(Mutex::new(vec![
        (1, first),
        (2, second.clone()),
        (1, refresh.clone()),
        (1, forced),
    ])));
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        transport.clone(),
    );
    let fetch = |security, force| {
        fetch_etf_nav_raw(&client, &store, cutoff, force, Some(&[security])).unwrap()
    };
    fetch(active.clone(), false);
    assert_eq!(read_cached_nav(&cache, id()).unwrap().len(), 21);
    fetch(active, false);
    assert_eq!(read_cached_nav(&cache, id()).unwrap().len(), 22);
    assert_eq!(cache.read_verified(&page_path(id(), 1)).unwrap().0, refresh);
    assert_eq!(cache.read_verified(&page_path(id(), 2)).unwrap().0, second);
    fetch(ended.clone(), false);
    fetch(ended, true);
    assert_eq!(read_cached_nav(&cache, id()).unwrap().len(), 1);
    assert!(transport.0.lock().unwrap().is_empty());
}

#[test]
fn offline_build_filters_dates_and_security_types_and_verifies_parquet() {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let cache = RawCache::new(store.raw_dir());
    let dates = [
        CALENDAR_START_DATE,
        day("2024-01-02"),
        day("2024-01-05"),
        day("2024-01-08"),
        day("2024-01-09"),
        day("2024-01-10"),
    ];
    let cutoff = day("2024-01-09");
    let stock_id = "600000.SH".parse().unwrap();
    let securities = [
        etf(dates[2], Some(dates[4])),
        SecurityInfo::stock(stock_id, Board::Main, "stock", dates[1], None).unwrap(),
    ];
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.to_vec()).unwrap())
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    let samples = [
        record("2024-01-11", "9", "9"),
        record("2024-01-10", "9", "9"),
        record("2024-01-09", "9", "9"),
        record("2024-01-08", "1.3456", ""),
        record("2024-01-08", "9", "9"),
        record("2024-01-06", "9", "9"),
        record("2024-01-05", "1.2345", "2.3456"),
        record("2024-01-02", "9", "9"),
    ];
    cache
        .write(
            &page_path(id(), 1),
            "fixture",
            200,
            &page(samples.len(), &samples),
        )
        .unwrap();
    cache
        .write(&page_path(stock_id, 1), "fixture", 200, b"ignored")
        .unwrap();

    assert_eq!(build_etf_nav(&store, dates[2]).unwrap().len(), 1);
    let rows = build_etf_nav(&store, cutoff).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.trade_date).collect::<Vec<_>>(),
        dates[2..4]
    );
    assert_eq!(rows[0].acc_nav, "2.3456".parse().unwrap());
    assert_eq!(rows[1].acc_nav, "1.3456".parse().unwrap());
    assert_eq!(store.read_etf_nav().unwrap(), rows);
    assert_eq!(store.verify_etf_nav().unwrap(), rows);
}
