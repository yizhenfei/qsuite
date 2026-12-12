use std::cell::RefCell;
use std::collections::VecDeque;

use qsuite_core::{Board, CALENDAR_START_DATE, Decimal, SecurityInfo, SettlementCycle};
use qsuite_store::DataStore;
use tempfile::tempdir;

use super::*;
use crate::{daily_basic, financial, margin, money_flow};

const TOKEN: &str = "offline-private-token";

thread_local! {
    static CLOCK: RefCell<(Instant, Vec<Duration>)> = RefCell::new((Instant::now(), Vec::new()));
}

fn now() -> Instant {
    CLOCK.with_borrow(|(now, _)| *now)
}

fn advance(duration: Duration) {
    CLOCK.with_borrow_mut(|(now, waits)| {
        *now += duration;
        waits.push(duration);
    });
}

fn waits() -> Vec<Duration> {
    CLOCK.with_borrow_mut(|(_, waits)| std::mem::take(waits))
}

impl<F> TushareTransport for F
where
    F: FnMut(&Value) -> Result<TushareResponse, TransportError>,
{
    fn post(&mut self, request: &Value) -> Result<TushareResponse, TransportError> {
        self(request)
    }
}

fn client(transport: impl TushareTransport + 'static) -> TushareClient {
    waits();
    let mut client = TushareClient::with_transport(TOKEN.into(), 130, 5000, transport).unwrap();
    client.sleep = advance;
    client.now = now;
    client
}

fn scripted(
    responses: impl IntoIterator<Item = Result<TushareResponse, TransportError>>,
) -> TushareClient {
    let mut responses: VecDeque<_> = responses.into_iter().collect();
    client(move |_: &Value| responses.pop_front().expect("unexpected request"))
}

fn reply(status: u16, value: Value) -> TushareResponse {
    TushareResponse {
        status,
        body: serde_json::to_vec(&value).unwrap(),
    }
}

fn page(fields: &[&str], rows: Value, more: Option<bool>) -> Value {
    let mut data = json!({"fields": fields, "items": rows});
    if let Some(more) = more {
        data["has_more"] = json!(more);
    }
    json!({"code": 0, "msg": null, "data": data})
}

#[test]
fn advances_by_actual_rows_with_or_without_has_more() {
    for explicit in [true, false] {
        let dir = tempdir().unwrap();
        let cache = RawCache::new(dir.path());
        let mut expected_offset = 0;
        let mut client = client(move |request: &Value| {
            assert_eq!(request["token"], TOKEN);
            assert_eq!(request["api_name"], "sample");
            assert_eq!(request["params"]["limit"], 5000);
            assert_eq!(request["params"]["offset"], expected_offset);
            let rows = match expected_offset {
                0 => json!([[1], [2]]),
                2 => json!([[3]]),
                3 if !explicit => json!([]),
                _ => panic!("unexpected page fetch"),
            };
            let has_more = explicit.then_some(expected_offset == 0);
            expected_offset += rows.as_array().unwrap().len();
            Ok(reply(200, page(&["value"], rows, has_more)))
        });
        let done = client
            .fetch_key(&cache, "test", "sample", "value", Map::new(), true)
            .unwrap();
        assert_eq!(
            done,
            Completion {
                pages: if explicit { 2 } else { 3 },
                total_rows: 3,
                complete: true
            }
        );
        assert_eq!(completed(&cache, "test").unwrap(), Some(done));
        let mut rows = Vec::new();
        assert!(
            read_pages(&cache, "test", |page| {
                rows.extend(page.items);
                Ok(())
            })
            .unwrap()
        );
        assert_eq!(rows, [vec![json!(1)], vec![json!(2)], vec![json!(3)]]);
        assert!(
            waits()
                .iter()
                .all(|&wait| wait == Duration::from_millis(130))
        );
    }
}

#[test]
fn backs_off_and_recovers_after_twenty_successes() {
    let mut responses = vec![
        Ok(reply(429, json!(TOKEN))),
        Err(TransportError::Transient),
        Ok(reply(
            200,
            json!({"code": -1, "msg": format!("超过访问频次 {TOKEN}")}),
        )),
    ];
    responses.extend((0..40).map(|_| Ok(reply(200, page(&[], json!([]), Some(false))))));
    let mut client = scripted(responses);
    let req = json!({});
    for _ in 0..19 {
        client.request(&req).unwrap();
    }
    assert_eq!(client.interval_ms(), 1000);
    client.request(&req).unwrap();
    assert_eq!(client.interval_ms(), 900);
    for _ in 0..20 {
        client.request(&req).unwrap();
    }
    assert_eq!(client.interval_ms(), 810);
    assert_eq!(
        waits()
            .into_iter()
            .filter(|d| d.as_secs() > 1)
            .collect::<Vec<_>>(),
        [5, 15, 30].map(Duration::from_secs)
    );
}

#[test]
fn caps_retries_and_permission_errors_are_immediate() {
    let mut transient = scripted((0..6).map(|_| Err(TransportError::Transient)));
    let error = transient.request(&json!({})).err().unwrap().to_string();
    assert!(error.contains("after 5 retries"));
    assert_eq!(waits(), [5, 15, 30, 60, 60].map(Duration::from_secs));
    let mut denied = scripted([Ok(reply(
        200,
        json!({
            "code": 40203, "msg": format!("rate limit {TOKEN}"), "data": {}
        }),
    ))]);
    let error = denied.request(&json!({})).err().unwrap().to_string();
    assert!(error.contains("permission denied") && !error.contains(TOKEN));
    assert!(waits().is_empty());
    assert_eq!(denied.interval_ms(), 130);
}

#[test]
fn redacts_cached_pages_metadata_and_errors() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let mut success = page(&["value"], json!([[TOKEN]]), Some(false));
    success["token"] = json!(TOKEN);
    success["data"]["token"] = json!(TOKEN);
    success["msg"] = json!(format!("Echo: {TOKEN}"));
    let mut client = scripted([
        Ok(reply(200, success)),
        Ok(reply(200, json!({"code": 99, "msg": TOKEN}))),
        Ok(TushareResponse {
            status: 200,
            body: TOKEN.as_bytes().to_vec(),
        }),
    ]);
    client
        .fetch_key(&cache, "test", "sample", "", Map::new(), true)
        .unwrap();
    for rel in [
        "tushare/test_p0.json",
        "tushare/test_p0.meta.json",
        "tushare/test.done.json",
    ] {
        let content = fs::read_to_string(cache.data_path(rel)).unwrap();
        assert!(!content.contains(TOKEN));
    }
    assert_eq!(cache.read_meta("tushare/test_p0.json").unwrap().url, URL);
    for _ in 0..2 {
        let error = client
            .fetch_key(&cache, "failure", "sample", "", Map::new(), true)
            .unwrap_err();
        assert!(!error.to_string().contains(TOKEN));
    }
}

#[test]
fn interrupted_or_capped_pagination_never_marks_completion() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let mut broken = scripted([
        Ok(reply(200, page(&["value"], json!([[1]]), Some(true)))),
        Err(TransportError::Permanent),
    ]);
    assert!(
        broken
            .fetch_key(&cache, "test", "sample", "", Map::new(), true)
            .is_err()
    );
    assert!(cache.is_valid("tushare/test_p0.json"));
    assert!(completed(&cache, "test").unwrap().is_none());
    assert!(!read_pages(&cache, "test", |_| panic!("incomplete page consumed")).unwrap());

    let mut capped =
        scripted((0..MAX_PAGES).map(|_| Ok(reply(200, page(&["value"], json!([[1]]), None)))));
    let error = capped
        .fetch_key(&cache, "test", "sample", "", Map::new(), true)
        .unwrap_err();
    assert!(error.to_string().contains("200 pages"));
    assert!(completed(&cache, "test").unwrap().is_none());
}

fn date(text: &str) -> TradeDate {
    text.parse().unwrap()
}

fn setup_store(store: &DataStore, calendar: &TradingCalendar, ids: &[&str]) {
    store.publish_trading_calendar(calendar).unwrap();
    let mut symbols = Vec::new();
    for &id in ids {
        let info = if id.starts_with("51") {
            SecurityInfo::etf(
                id.parse().unwrap(),
                id,
                CALENDAR_START_DATE,
                None,
                SettlementCycle::TPlus1,
            )
        } else {
            SecurityInfo::stock(
                id.parse().unwrap(),
                Board::Main,
                id,
                CALENDAR_START_DATE,
                None,
            )
        };
        symbols.push(info.unwrap());
    }
    store.publish_security_info(&symbols).unwrap();
}

#[test]
fn daily_builds_convert_exact_units_and_clamp_dirty_values() {
    let dir = tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let cache = RawCache::new(store.raw_dir());
    let day = date("2010-03-31");
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, day]).unwrap();
    setup_store(&store, &calendar, &["510300.SH", "600000.SH"]);
    let mut audit = AuditLog::create(&store.logs_dir(), "test").unwrap();
    let mut client = client(|request: &Value| {
        assert_eq!(request["params"]["trade_date"], "20100331");
        let response = match request["api_name"].as_str().unwrap() {
            "daily_basic" => page(
                &[
                    "ts_code",
                    "trade_date",
                    "turnover_rate",
                    "dv_ratio",
                    "pe",
                    "ps",
                    "free_share",
                ],
                json!([
                    ["510300.SH", "20100331", "5", null, null, null, null],
                    ["800001.BJ", "20100331", "5", null, null, null, null],
                    [
                        "600000.SH",
                        "20100331",
                        "0.5807",
                        "-1",
                        "99999999999999.99995",
                        "1.23455",
                        "1.23455"
                    ],
                ]),
                Some(false),
            ),
            "margin_detail" => page(
                &[
                    "ts_code",
                    "trade_date",
                    "rzye",
                    "rzmre",
                    "rzche",
                    "rqye",
                    "rqyl",
                    "rqmcl",
                    "rqchl",
                ],
                json!([[
                    "510300.SH",
                    "20100331",
                    null,
                    "-1",
                    null,
                    null,
                    "2.5",
                    -1,
                    null
                ]]),
                Some(false),
            ),
            "moneyflow" => page(
                &[
                    "ts_code",
                    "trade_date",
                    "buy_sm_vol",
                    "buy_sm_amount",
                    "sell_sm_vol",
                    "sell_sm_amount",
                    "net_mf_vol",
                    "net_mf_amount",
                ],
                json!([[
                    "600000.SH",
                    "20100331",
                    "1.005",
                    "0.123456785",
                    "-0.001",
                    "-1",
                    "-1.005",
                    "-0.123456785"
                ]]),
                Some(false),
            ),
            _ => panic!("unexpected endpoint"),
        };
        Ok(reply(200, response))
    });
    let options = FetchOptions {
        cutoff: day,
        force: false,
        allow_coverage_lag: false,
    };
    daily_basic::fetch(&mut client, &cache, &calendar, options, &mut audit, |_| {}).unwrap();
    margin::fetch(&mut client, &cache, &calendar, options, &mut audit, |_| {}).unwrap();
    money_flow::fetch(&mut client, &cache, &calendar, options, &mut audit, |_| {}).unwrap();

    daily_basic::build(&store, day, &mut audit).unwrap();
    margin::build(&store, day, &mut audit).unwrap();
    money_flow::build(&store, day, &mut audit).unwrap();
    let basic = store.read_daily_basic_year(2010).unwrap();
    assert_eq!(basic.len(), 1);
    assert_eq!(basic[0].turnover_rate, Some(Decimal::new(5807, 6)));
    assert_eq!(basic[0].dv_ratio, None);
    assert_eq!(basic[0].pe, None);
    assert_eq!(basic[0].ps, Some(Decimal::new(12346, 4)));
    assert_eq!(basic[0].free_share, Some(12346));

    let margin = store.read_margin_trading_year(2010).unwrap();
    assert_eq!(margin.len(), 1);
    assert_eq!(margin[0].margin_balance, Decimal::ZERO);
    assert_eq!(margin[0].margin_buy, Decimal::ZERO);
    assert_eq!(margin[0].short_volume, 3);
    assert_eq!(margin[0].short_sell_volume, 0);
    assert_eq!(margin[0].margin_repay, None);

    let flow = store.read_money_flow_year(2010).unwrap();
    assert_eq!(flow.len(), 1);
    assert_eq!(flow[0].buy_sm_vol, 101);
    assert_eq!(flow[0].buy_sm_amount, Decimal::new(12_345_679, 4));
    assert_eq!(flow[0].net_mf_vol, -101);
    assert_eq!(flow[0].net_mf_amount, Decimal::new(-12_345_679, 4));
    assert_eq!(flow[0].sell_sm_vol, 0);
    assert_eq!(flow[0].sell_sm_amount, Decimal::ZERO);

    let log = fs::read_to_string(audit.path()).unwrap();
    for field in ["dv_ratio", "pe", "rzye", "rzmre", "sell_sm_vol"] {
        assert!(log.contains(field), "missing audit for {field}");
    }
    assert!(!log.contains(TOKEN));
}

#[test]
fn daily_freeze_requires_a_marker_and_publication_lag_stays_refreshable() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let history = date("2010-03-31");
    let cutoff = date("2010-04-01");
    let calendar = TradingCalendar::new(vec![history, cutoff]).unwrap();
    let mut audit = AuditLog::create(dir.path(), "fetch").unwrap();
    let make_client = || {
        client(move |request: &Value| {
            assert_eq!(request["params"]["trade_date"], "20100331");
            Ok(reply(200, page(&[], json!([[]]), Some(false))))
        })
    };
    let mut history_client = make_client();
    daily_basic::fetch(
        &mut history_client,
        &cache,
        &calendar,
        FetchOptions {
            cutoff: history,
            force: false,
            allow_coverage_lag: false,
        },
        &mut audit,
        |_| {},
    )
    .unwrap();
    let mut strict_refresh = client(|request: &Value| {
        assert_eq!(request["params"]["trade_date"], "20100401");
        Ok(reply(200, page(&[], json!([]), None)))
    });
    daily_basic::fetch(
        &mut strict_refresh,
        &cache,
        &calendar,
        FetchOptions {
            cutoff,
            force: false,
            allow_coverage_lag: false,
        },
        &mut audit,
        |_| {},
    )
    .unwrap_err();
    let mut refresh = client(|request: &Value| {
        assert_eq!(request["params"]["trade_date"], "20100401");
        Ok(reply(200, page(&[], json!([]), None)))
    });
    let options = FetchOptions {
        cutoff,
        force: false,
        allow_coverage_lag: true,
    };
    for _ in 0..2 {
        daily_basic::fetch(&mut refresh, &cache, &calendar, options, &mut audit, |_| {}).unwrap();
    }
    assert!(cache.is_valid("tushare/daily_basic/2010/2010-04-01_p0.json"));
    assert!(
        completed(&cache, "daily_basic/2010/2010-04-01")
            .unwrap()
            .is_none()
    );
    assert!(
        fs::read_to_string(audit.path())
            .unwrap()
            .contains("publication_pending")
    );
    let mut margin_client = scripted([Ok(reply(200, page(&[], json!([]), None)))]);
    margin::fetch(
        &mut margin_client,
        &cache,
        &calendar,
        FetchOptions {
            cutoff: date("2010-04-04"),
            force: false,
            allow_coverage_lag: true,
        },
        &mut audit,
        |_| {},
    )
    .unwrap_err();
    let margin_calendar = TradingCalendar::new(vec![cutoff]).unwrap();
    let mut margin_strict = scripted([Ok(reply(200, page(&[], json!([]), None)))]);
    margin::fetch(
        &mut margin_strict,
        &cache,
        &margin_calendar,
        FetchOptions {
            cutoff: date("2010-04-04"),
            force: false,
            allow_coverage_lag: false,
        },
        &mut audit,
        |_| {},
    )
    .unwrap_err();
    let mut margin_client = scripted([Ok(reply(200, page(&[], json!([]), None)))]);
    margin::fetch(
        &mut margin_client,
        &cache,
        &margin_calendar,
        FetchOptions {
            cutoff: date("2010-04-04"),
            force: false,
            allow_coverage_lag: true,
        },
        &mut audit,
        |_| {},
    )
    .unwrap();
    assert!(
        completed(&cache, "margin_detail/2010/2010-04-01")
            .unwrap()
            .is_none()
    );
}

#[test]
fn financial_build_enforces_pit_and_keeps_distinct_restatements() {
    let dir = tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let cache = RawCache::new(store.raw_dir());
    let latest = date("2004-05-05");
    let cutoff = date("2004-05-15");
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, latest]).unwrap();
    setup_store(
        &store,
        &calendar,
        &[
            "600000.SH",
            "600001.SH",
            "600002.SH",
            "600003.SH",
            "600004.SH",
        ],
    );
    let mut audit = AuditLog::create(&store.logs_dir(), "test").unwrap();
    let mut client = client(|req: &Value| {
        assert_eq!(req["params"]["period"], "20040331");
        let api = req["api_name"].as_str().unwrap();
        assert_eq!(
            req["params"].get("report_type"),
            (api != "fina_indicator_vip").then(|| json!("1")).as_ref()
        );
        let body = match api {
            "income_vip" => page(
                &[
                    "ts_code",
                    "end_date",
                    "ann_date",
                    "f_ann_date",
                    "update_flag",
                    "comp_type",
                    "revenue",
                    "total_revenue",
                ],
                json!([
                    [
                        "600000.SH",
                        "20040331",
                        "20040429",
                        "20040412",
                        null,
                        "1",
                        "101.23455",
                        null
                    ],
                    [
                        "600000.SH",
                        "20040331",
                        "20040411",
                        "20040504",
                        "1",
                        "1",
                        "104",
                        null
                    ],
                    [
                        "600001.SH",
                        "20040331",
                        "20040410",
                        null,
                        "0",
                        "1",
                        "1",
                        null
                    ],
                    [
                        "600001.SH",
                        "20040331",
                        "20040410",
                        null,
                        "1",
                        "1",
                        "2",
                        null
                    ],
                    [
                        "600002.SH",
                        "20040331",
                        "20040508",
                        null,
                        "0",
                        "1",
                        "50",
                        null
                    ],
                    [
                        "600003.SH",
                        "20040331",
                        "20040329",
                        null,
                        "0",
                        "1",
                        "3",
                        "1e20"
                    ],
                    [
                        "600004.SH",
                        "20040331",
                        "20040410",
                        null,
                        "1",
                        "1",
                        "4",
                        null
                    ],
                ]),
                Some(false),
            ),
            "balancesheet_vip" => page(
                &[
                    "ts_code",
                    "end_date",
                    "ann_date",
                    "update_flag",
                    "total_assets",
                ],
                json!([
                    ["600000.SH", "20040331", "20040413", "0", "700"],
                    ["600000.SH", "20040331", "20040505", "1", "800"],
                ]),
                Some(false),
            ),
            "cashflow_vip" => page(
                &[
                    "ts_code",
                    "end_date",
                    "ann_date",
                    "update_flag",
                    "n_cashflow_act",
                ],
                json!([["600000.SH", "20040331", "20040414", "0", "500"],]),
                Some(false),
            ),
            "fina_indicator_vip" => page(
                &["ts_code", "end_date", "ann_date", "update_flag", "roe"],
                json!([
                    ["600000.SH", "20040331", "20040415", "0", "0.58075"],
                    ["600000.SH", "20040331", "20040503", "1", "12.1"],
                    ["600004.SH", "20040331", "20040416", "0", "4"],
                ]),
                Some(false),
            ),
            _ => panic!("unexpected endpoint"),
        };
        Ok(reply(200, body))
    });
    financial::fetch(
        &mut client,
        &cache,
        FetchOptions {
            cutoff,
            force: false,
            allow_coverage_lag: false,
        },
        |_| {},
    )
    .unwrap();
    financial::build(&store, cutoff, &mut audit).unwrap();
    let rows = store.verify_financial_report().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.security_id.code(), row.ann_date, row.update_flag))
            .collect::<Vec<_>>(),
        [
            ("600000", date("2004-04-15"), 0),
            ("600000", latest, 1),
            ("600001", date("2004-04-10"), 1),
            ("600003", date("2004-04-30"), 0),
            ("600004", date("2004-04-10"), 1),
        ]
    );
    assert_eq!(rows[0].roe, Some(Decimal::new(5808, 6)));
    assert_eq!(rows[0].total_revenue, Some(Decimal::new(1_012_346, 4)));
    assert_eq!(rows[0].n_cashflow_act, Some(Decimal::from(500)));
    assert_eq!(rows[1].total_assets, Some(Decimal::from(800)));
    assert_eq!(rows[2].total_revenue, Some(Decimal::from(2)));
    assert_eq!(rows[3].total_revenue, None);
    assert_eq!(rows[4].roe, None);

    financial::build(&store, date("2004-04-15"), &mut audit).unwrap();
    let rows = store.read_financial_report().unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.ann_date <= date("2004-04-15")));
    let log = fs::read_to_string(audit.path()).unwrap();
    assert!(log.contains("statutory_disclosure_deadline") && log.contains("total_revenue"));
}

#[test]
fn financial_fetch_refreshes_six_periods_even_if_the_oldest_is_over_540_days() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let cutoff = date("2006-09-29");
    let mut all = client(|_: &Value| Ok(reply(200, page(&[], json!([]), None))));
    let options = FetchOptions {
        cutoff,
        force: false,
        allow_coverage_lag: false,
    };
    financial::fetch(&mut all, &cache, options, |_| {}).unwrap();
    assert_eq!(
        completed(&cache, "income_vip/20041231").unwrap(),
        Some(Completion {
            pages: 1,
            total_rows: 0,
            complete: true
        })
    );
    assert!(cutoff.days_since_epoch() - date("2005-03-31").days_since_epoch() > 540);

    let mut expected = [
        "20050331", "20050630", "20050930", "20051231", "20060331", "20060630",
    ]
    .into_iter()
    .flat_map(|period| std::iter::repeat_n(period, 4));
    let mut refresh = client(move |req: &Value| {
        assert_eq!(
            req["params"]["period"],
            expected.next().expect("unexpected refresh")
        );
        Ok(reply(200, page(&[], json!([]), None)))
    });
    let mut progress = Vec::new();
    financial::fetch(&mut refresh, &cache, options, |p| progress.push(p)).unwrap();
    assert_eq!(progress.len(), 10);
    assert_eq!(waits().len(), 23);
}

#[path = "tushare_phase2_tests.rs"]
mod phase2;

#[test]
fn q3_partial_restatement_backfills_only_disclosed_statements() {
    let dir = tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let cutoff = date("2004-10-31");
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, cutoff]).unwrap();
    setup_store(&store, &calendar, &["600000.SH", "600001.SH"]);
    let mut audit = AuditLog::create(&store.logs_dir(), "test").unwrap();
    let mut client = client(|req: &Value| {
        let body = match (req["params"]["period"].as_str(), req["api_name"].as_str()) {
            (Some("20040930"), Some("income_vip")) => page(
                &["ts_code", "end_date", "ann_date", "update_flag", "revenue"],
                json!([
                    ["600000.SH", "20040930", "20041025", "1", "50"],
                    ["600001.SH", "20040930", "20041025", "1", "60"]
                ]),
                Some(false),
            ),
            (Some("20040930"), Some("balancesheet_vip")) => page(
                &[
                    "ts_code",
                    "end_date",
                    "ann_date",
                    "update_flag",
                    "total_assets",
                ],
                json!([
                    ["600000.SH", "20040930", "20041025", "0", "1000"],
                    ["600001.SH", "20040930", "20041026", "0", "1100"]
                ]),
                Some(false),
            ),
            _ => page(&[], json!([]), None),
        };
        Ok(reply(200, body))
    });
    financial::fetch(
        &mut client,
        &RawCache::new(store.raw_dir()),
        FetchOptions {
            cutoff,
            force: false,
            allow_coverage_lag: false,
        },
        |_| {},
    )
    .unwrap();
    financial::build(&store, cutoff, &mut audit).unwrap();
    let rows = store.verify_financial_report().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (
                r.security_id.code(),
                r.ann_date,
                r.update_flag,
                r.total_assets
            ))
            .collect::<Vec<_>>(),
        [
            ("600000", date("2004-10-25"), 1, Some(Decimal::from(1000))),
            ("600001", date("2004-10-25"), 1, None),
            ("600001", date("2004-10-26"), 0, Some(Decimal::from(1100))),
        ]
    );
}
