use qsuite_store::VerifyOptions;

use super::*;
use crate::{events, forecast, fund_share, index_weight};

struct Fixture {
    _dir: tempfile::TempDir,
    store: DataStore,
    cache: RawCache,
    calendar: TradingCalendar,
    audit: AuditLog,
}

impl Fixture {
    fn new(dates: &[&str]) -> Self {
        let dir = tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let calendar = TradingCalendar::new(
            std::iter::once(CALENDAR_START_DATE)
                .chain(dates.iter().map(|text| date(text)))
                .collect(),
        )
        .unwrap();
        setup_store(&store, &calendar, &["510300.SH", "600000.SH"]);
        let cache = RawCache::new(store.raw_dir());
        let audit = AuditLog::create(&store.logs_dir(), "phase2").unwrap();
        Self {
            _dir: dir,
            store,
            cache,
            calendar,
            audit,
        }
    }

    fn seed(&self, key: &str, fields: &[&str], items: Value) {
        let mut client = scripted([Ok(reply(200, page(fields, items, Some(false))))]);
        client
            .fetch_key(
                &self.cache,
                key,
                key.split('/').next().unwrap(),
                &fields.join(","),
                Map::new(),
                true,
            )
            .unwrap();
    }

    fn options(&self) -> FetchOptions {
        FetchOptions {
            cutoff: self.calendar.last(),
            force: false,
            allow_coverage_lag: false,
        }
    }

    fn audit_text(&self) -> String {
        fs::read_to_string(self.audit.path()).unwrap()
    }
}

#[test]
fn forecast_and_express_filter_pit_and_prefer_corrections() {
    let mut data = Fixture::new(&["2005-04-29"]);
    data.seed(
        "forecast_vip/20050331",
        &[
            "ts_code",
            "end_date",
            "ann_date",
            "type",
            "p_change_min",
            "p_change_max",
            "net_profit_min",
            "net_profit_max",
            "last_parent_net",
            "first_ann_date",
            "update_flag",
        ],
        json!([
            [
                "600000.SH",
                "20050331",
                "20050429",
                "修正",
                "-12.34565",
                "1e21",
                "1.0025",
                "1e26",
                "-0.25",
                "20050410",
                "1"
            ],
            [
                "600000.SH",
                "20050331",
                "20050429",
                "初报",
                "99",
                null,
                "2",
                null,
                null,
                null,
                0
            ],
            [
                "600000.SH",
                "20050331",
                "20050410",
                "初报",
                "10",
                null,
                "3",
                null,
                null,
                null,
                0
            ],
            [
                "600000.SH",
                "20050331",
                "20050430",
                "未来",
                null,
                null,
                null,
                null,
                null,
                null,
                1
            ],
            [
                "600000.SH",
                "20050331",
                null,
                "缺失",
                null,
                null,
                null,
                null,
                null,
                null,
                1
            ],
            [
                "510300.SH",
                "20050331",
                "20050428",
                "基金",
                null,
                null,
                null,
                null,
                null,
                null,
                1
            ],
        ]),
    );
    data.seed(
        "express_vip/20050331",
        &[
            "ts_code",
            "end_date",
            "ann_date",
            "revenue",
            "n_income",
            "total_hldr_eqy_exc_min_int",
            "diluted_roe",
            "update_flag",
        ],
        json!([
            [
                "600000.SH",
                "20050331",
                "20050420",
                "111",
                null,
                null,
                null,
                0
            ],
            [
                "600000.SH",
                "20050331",
                "20050420",
                "234.56785",
                "-5",
                "100.002",
                "12.3456",
                1
            ],
            [
                "600000.SH",
                "20050331",
                "20050430",
                "555",
                null,
                null,
                null,
                0
            ],
            ["600000.SH", "20050331", null, "555", null, null, null, 0],
            [
                "800001.BJ",
                "20050331",
                "20050420",
                "555",
                null,
                null,
                null,
                0
            ],
        ]),
    );
    let cutoff = data.options().cutoff;
    forecast::build(&data.store, cutoff, &mut data.audit).unwrap();
    let forecast = data.store.read_forecast().unwrap();
    assert_eq!(forecast.len(), 2);
    assert_eq!(forecast[0].ann_date, date("2005-04-10"));
    assert_eq!(forecast[1].ann_date, cutoff);
    assert_eq!(forecast[1].first_ann_date, Some(date("2005-04-10")));
    assert_eq!(forecast[1].update_flag, 1);
    assert_eq!(forecast[1].forecast_type, "修正");
    assert_eq!(forecast[1].net_profit_min, Some(Decimal::from(10_025)));
    assert_eq!(forecast[1].last_parent_net, Some(Decimal::from(-2_500)));
    assert_eq!(forecast[1].p_change_min, Some(Decimal::new(-123_457, 6)));
    assert_eq!(forecast[1].p_change_max, None);
    assert_eq!(forecast[1].net_profit_max, None);
    let express = data.store.read_express().unwrap();
    assert_eq!(express.len(), 1);
    assert_eq!(express[0].update_flag, 1);
    assert_eq!(express[0].revenue, Some(Decimal::new(2_345_679, 4)));
    assert_eq!(express[0].n_income, Some(Decimal::from(-5)));
    assert_eq!(express[0].equity_attr_p, Some(Decimal::new(100_002, 3)));
    assert_eq!(express[0].diluted_roe, Some(Decimal::new(123_456, 6)));
    let audit = data.audit_text();
    assert_eq!(audit.matches("ann_date_skipped").count(), 4);
    assert!(audit.contains("p_change_max: invalid or out-of-range value"));
    assert!(audit.contains("net_profit_max: invalid or out-of-range value"));
}

#[test]
fn forecast_fetch_freezes_completed_old_periods_and_refreshes_latest_six() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let options = FetchOptions {
        cutoff: date("2006-12-30"),
        force: false,
        allow_coverage_lag: false,
    };
    let mut empty = client(|req: &Value| {
        assert_eq!(req["params"]["period"].as_str().unwrap().len(), 8);
        Ok(reply(200, page(&[], json!([]), None)))
    });
    forecast::fetch(&mut empty, &cache, options, |_| {}).unwrap();
    for api in ["forecast_vip", "express_vip"] {
        let done = completed(&cache, &format!("{api}/20050331"))
            .unwrap()
            .unwrap();
        assert_eq!(done.total_rows, 0);
    }
    assert!(options.cutoff.days_since_epoch() - date("2005-06-30").days_since_epoch() > 540);
    let mut expected = [
        "20050630", "20050930", "20051231", "20060331", "20060630", "20060930",
    ]
    .into_iter()
    .flat_map(|period| ["forecast_vip", "express_vip"].map(|api| (api, period)));
    let mut refreshing = client(move |request: &Value| {
        let (api, period) = expected.next().expect("unexpected refresh");
        assert_eq!(request["api_name"], api);
        assert_eq!(request["params"]["period"], period);
        Ok(reply(200, page(&[], json!([]), None)))
    });
    forecast::fetch(&mut refreshing, &cache, options, |_| {}).unwrap();
    assert_eq!(waits().len(), 11);
}

#[test]
fn index_weights_use_calendar_and_reject_out_of_range_source_weights() {
    let mut data = Fixture::new(&["2005-03-30", "2005-03-31", "2005-04-01"]);
    data.seed(
        "index_weight/000300_SH/2005",
        &["index_code", "con_code", "trade_date", "weight"],
        json!([
            ["000300.SH", "600000.SH", "20050331", "40"],
            ["000300.SH", "600000.SH", "20050330", "100"],
            ["000300.SH", "600000.SH", "20050331", "3.912"],
            ["000300.SH", "600000.SH", "20050331", "100.00001"],
            ["000300.SH", "600000.SH", "20050331", "-0.00001"],
            ["000300.SH", "600000.SH", "20050329", "20"],
            ["000300.SH", "600000.SH", "20050401", "20"],
            ["000300.SH", "510300.SH", "20050331", "10"],
            ["000300.SH", "600001.SH", "20050331", "10"],
        ]),
    );
    index_weight::build(&data.store, date("2005-03-31"), &mut data.audit).unwrap();
    let rows = data.store.read_index_weight().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].trade_date, date("2005-03-30"));
    assert_eq!(rows[0].weight, Decimal::ONE);
    assert_eq!(rows[1].weight, Decimal::new(39_120, 6));
    let audit = data.audit_text();
    assert!(audit.contains("weight: negative value"));
    assert!(audit.contains("weight: invalid or out-of-range value"));
}

#[test]
fn index_fetch_sanitizes_keys_and_freezes_prior_years() {
    let dir = tempdir().unwrap();
    let cache = RawCache::new(dir.path());
    let options = FetchOptions {
        cutoff: date("2006-02-01"),
        force: false,
        allow_coverage_lag: false,
    };
    let mut initial = client(|req: &Value| {
        let params = &req["params"];
        assert!(
            qsuite_core::PHASE2_WEIGHT_INDICES.contains(&params["index_code"].as_str().unwrap())
        );
        match params["start_date"].as_str() {
            Some("20050101") => assert_eq!(params["end_date"], "20051231"),
            Some("20060101") => assert_eq!(params["end_date"], "20060201"),
            _ => panic!("unexpected year"),
        }
        Ok(reply(200, page(&[], json!([]), None)))
    });
    index_weight::fetch(&mut initial, &cache, options, |_| {}).unwrap();
    assert!(
        completed(&cache, "index_weight/000300_SH/2005")
            .unwrap()
            .is_some()
    );
    let mut refresh = client(|req: &Value| {
        assert_eq!(req["params"]["start_date"], "20060101");
        Ok(reply(200, page(&[], json!([]), None)))
    });
    index_weight::fetch(&mut refresh, &cache, options, |_| {}).unwrap();
    assert_eq!(waits().len(), qsuite_core::PHASE2_WEIGHT_INDICES.len() - 1);
}

#[test]
fn event_builds_apply_pit_fallbacks_aggregate_and_publish_partitions() {
    let mut data = Fixture::new(&["2014-01-02", "2014-01-03", "2014-01-08", "2014-01-09"]);
    data.seed(
        "share_float/2014-01",
        &[
            "ts_code",
            "ann_date",
            "float_date",
            "float_share",
            "float_ratio",
            "holder_name",
            "share_type",
        ],
        json!([
            ["600000.SH", "20140108", "20140115", "10", "3.912", "A", "X"],
            ["600000.SH", "20140108", "20140115", "10", "3.912", "A", "X"],
            ["600000.SH", "20140108", "20140115", "20", "0.088", "A", "Y"],
            ["600000.SH", "20140108", "20140115", "30", "1", "B", "X"],
            ["600000.SH", null, "20140109", "8", null, "A", "X"],
            ["600000.SH", null, "20140115", "200", "1", "C", "X"],
            ["600000.SH", "20140110", "20140115", "200", "1", "D", "X"],
            ["600000.SH", "malformed", "20140109", "200", "1", "A", "X"],
            ["510300.SH", "20140109", "20140115", "500", "1", "E", "X"],
        ]),
    );
    data.seed(
        "stk_holdertrade/2014-01",
        &[
            "ts_code",
            "ann_date",
            "in_de",
            "holder_type",
            "change_vol",
            "change_ratio",
            "avg_price",
        ],
        json!([
            ["600000.SH", "20140109", "IN", "P", "10", "1", "1.000049"],
            ["600000.SH", "20140109", "IN", "P", "30", "3", "1.000090"],
            ["600000.SH", "20140109", "IN", "P", "60", null, null],
            ["600000.SH", "20140109", "DE", "G", "8", "0.5", "10.25"],
            ["600000.SH", "20140109", "IN", "P", "0", null, "900"],
            ["600000.SH", "20140109", "UP", "P", "300", "3", "10"],
            ["600000.SH", "20140109", "IN", "U", "300", "3", "10"],
            ["600000.SH", "20140110", "IN", "P", "300", "3", "10"],
        ]),
    );
    data.seed(
        "repurchase/2014",
        &[
            "ts_code",
            "ann_date",
            "end_date",
            "proc",
            "vol",
            "amount",
            "high_limit",
            "low_limit",
        ],
        json!([
            [
                "600000.SH",
                "20140109",
                "20140201",
                "实施",
                "20",
                "100",
                "10",
                "5"
            ],
            [
                "600000.SH",
                "20140109",
                "20140201",
                "实施",
                "21",
                "125.12345",
                "-10",
                "4.25"
            ],
            [
                "600000.SH",
                "20140109",
                null,
                "预案",
                null,
                null,
                null,
                null
            ],
            [
                "600000.SH",
                "20140110",
                null,
                "新进度",
                "21",
                null,
                null,
                null
            ],
            ["600000.SH", "20140109", null, " ", "21", null, null, null],
        ]),
    );
    data.seed(
        "pledge_stat/2014/2014-01-03",
        &[
            "ts_code",
            "end_date",
            "pledge_count",
            "unrest_pledge",
            "rest_pledge",
            "total_share",
            "pledge_ratio",
        ],
        json!([
            ["600000.SH", "20140103", 1, "1", "0.00015", "30", "12.55"],
            [
                "600000.SH",
                "20140103",
                2,
                "1.2345",
                "0.00015",
                "30",
                "12.56"
            ],
            ["600000.SH", "20140110", 3, "1", "2", "30", "1"],
            ["510300.SH", "20140103", 4, "1", "2", "30", "1"],
        ]),
    );
    data.seed(
        "pledge_stat/2014/2014-01-09",
        &[
            "ts_code",
            "end_date",
            "pledge_count",
            "unrest_pledge",
            "rest_pledge",
            "total_share",
            "pledge_ratio",
        ],
        json!([["600000.SH", "20140109", 3, "1", "2", "30", "1"]]),
    );
    data.seed(
        "stk_holdernumber/2014-01",
        &["ts_code", "ann_date", "end_date", "holder_num"],
        json!([
            ["600000.SH", "20140109", "20131231", 125],
            ["600000.SH", "20140109", "20131231", 126],
            ["600000.SH", null, "20140108", 150],
            ["600000.SH", null, "20140110", 500],
            ["600000.SH", "20140110", "20140109", 800],
            ["600000.SH", "20140109", "20140109", 0],
        ]),
    );
    let cutoff = data.options().cutoff;
    let manifest = events::build(&data.store, cutoff, &mut data.audit).unwrap();
    let floats = data.store.read_share_float().unwrap();
    assert_eq!(floats.len(), 2);
    assert_eq!(floats[0].ann_date, cutoff);
    assert_eq!(floats[0].float_share, 8);
    assert_eq!(floats[1].float_date, date("2014-01-15"));
    assert_eq!(floats[1].float_share, 60);
    assert_eq!(floats[1].float_ratio, Some(Decimal::new(5, 2)));
    let trades = data.store.read_holder_trade().unwrap();
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].in_de, "DE");
    assert_eq!(trades[1].change_vol, 100);
    assert_eq!(trades[1].change_ratio, Some(Decimal::new(4, 2)));
    assert_eq!(trades[1].avg_price, Some(Decimal::new(10_001, 4)));
    let repurchases = data.store.read_repurchase().unwrap();
    assert_eq!(repurchases.len(), 2);
    let active = repurchases.iter().find(|row| row.proc == "实施").unwrap();
    assert_eq!(active.vol, Some(21));
    assert_eq!(active.amount, Some(Decimal::new(1_251_235, 4)));
    assert_eq!(active.high_limit, None);
    let pledges = data.store.read_pledge_stat_year(2014).unwrap();
    assert_eq!(pledges.len(), 2);
    assert_eq!(pledges[0].pledge_count, 2);
    assert_eq!(pledges[0].unrest_pledge, 12_345);
    assert_eq!(pledges[0].rest_pledge, 2);
    assert_eq!(pledges[0].total_share, 300_000);
    assert_eq!(pledges[0].pledge_ratio, Decimal::new(1_256, 4));
    assert_eq!(
        manifest.tables.pledge_stat.unwrap().partitions[0].year,
        2014
    );
    let holders = data.store.read_holder_number().unwrap();
    assert_eq!(holders.len(), 2);
    assert_eq!(holders[0].holder_num, 126);
    assert_eq!(holders[1].ann_date, holders[1].end_date);
    assert_eq!(holders[1].holder_num, 150);
    let audit = data.audit_text();
    assert_eq!(audit.matches("ann_date_fallback").count(), 4);
    assert_eq!(audit.matches("invalid_holder_trade_kind").count(), 2);
    assert!(audit.contains("high_limit: negative value"));
}

#[test]
fn event_fetch_uses_iso_week_ends_and_calendar_windows() {
    let data = Fixture::new(&[
        "2014-12-30",
        "2015-01-02",
        "2015-01-08",
        "2015-01-09",
        "2015-01-15",
    ]);
    let requests = std::rc::Rc::new(RefCell::new(Vec::new()));
    let log = requests.clone();
    let mut transport = client(move |req: &Value| {
        log.borrow_mut().push(req.clone());
        Ok(reply(200, page(&[], json!([]), None)))
    });
    let options = data.options();
    events::fetch(&mut transport, &data.cache, &data.calendar, options, |_| {}).unwrap();
    {
        let log = requests.borrow();
        for (api, start, end) in [
            ("share_float", "20060101", "20060131"),
            ("stk_holdertrade", "20080101", "20080131"),
            ("repurchase", "20110101", "20111231"),
            ("stk_holdernumber", "20050101", "20050131"),
        ] {
            let first = log.iter().find(|req| req["api_name"] == api).unwrap();
            assert_eq!(first["params"]["start_date"], start);
            assert_eq!(first["params"]["end_date"], end);
        }
        let dates: Vec<_> = log
            .iter()
            .filter(|req| req["api_name"] == "pledge_stat")
            .map(|req| req["params"]["end_date"].as_str().unwrap())
            .collect();
        assert_eq!(dates, ["20150102", "20150109", "20150115"]);
    }
    assert!(
        completed(&data.cache, "pledge_stat/2015/2015-01-02")
            .unwrap()
            .is_some()
    );
    requests.borrow_mut().clear();
    events::fetch(&mut transport, &data.cache, &data.calendar, options, |_| {}).unwrap();
    let log = requests.borrow();
    assert_eq!(log.len(), 5);
    assert!(
        log.iter()
            .all(|req| req["params"]["start_date"] == "20150101"
                || req["params"]["end_date"] == "20150115")
    );
}

#[test]
fn fund_share_build_filters_etfs_rounds_shares_and_verifies_coverage() {
    let mut data = Fixture::new(&["2010-01-04", "2010-01-05", "2011-01-04"]);
    let fields = ["ts_code", "trade_date", "fd_share"];
    data.seed(
        "fund_share/2010/2010-01-04",
        &fields,
        json!([
            ["510300.SH", "20100104", "1"],
            ["510300.SH", "20100104", "1.23455"],
            ["510300.SH", "20100104", "-0.00001"],
            ["600000.SH", "20100104", "2"],
            ["159001.SZ", "20100104", "2"],
            ["510300.SH", "20100105", "2"],
        ]),
    );
    data.seed(
        "fund_share/2011/2011-01-04",
        &fields,
        json!([["510300.SH", "20110104", "2.00004"]]),
    );
    let cutoff = data.options().cutoff;
    let manifest = fund_share::build(&data.store, cutoff, &mut data.audit).unwrap();
    let table = manifest.tables.fund_share.unwrap();
    assert_eq!(table.partitions.len(), 2);
    assert_eq!(table.row_count, 2);
    assert_eq!(table.latest_trade_date.as_deref(), Some("2011-01-04"));
    assert_eq!(
        data.store.read_fund_share_year(2010).unwrap()[0].fund_share,
        12_346
    );
    assert_eq!(
        data.store.read_fund_share_year(2011).unwrap()[0].fund_share,
        20_000
    );
    assert!(data.audit_text().contains("fd_share: negative value"));
    for allow_coverage_lag in [false, true] {
        let report = data
            .store
            .verify_all_report_with_options(VerifyOptions { allow_coverage_lag })
            .unwrap();
        let issue = report
            .issues
            .iter()
            .find(|issue| issue.table == "fund_share");
        assert_eq!(issue.is_none(), allow_coverage_lag);
        if let Some(issue) = issue {
            assert!(format!("{issue:?}").contains("2010-01-05"));
        }
    }
}

#[test]
fn fund_share_fetch_allows_only_unpublished_tail_and_keeps_it_refreshable() {
    let mut data = Fixture::new(&["2009-12-31", "2010-01-04", "2010-01-05"]);
    let mut options = data.options();
    let mut empty = client(|req: &Value| {
        assert_eq!(req["api_name"], "fund_share");
        assert_eq!(
            req["fields"],
            "ts_code,trade_date,fd_share,fund_type,market"
        );
        assert!(matches!(
            req["params"]["trade_date"].as_str(),
            Some("20100104" | "20100105")
        ));
        Ok(reply(200, page(&[], json!([]), None)))
    });
    let fields = ["ts_code", "trade_date", "fd_share"];
    assert!(
        fund_share::fetch(
            &mut empty,
            &data.cache,
            &data.calendar,
            options,
            &mut data.audit,
            |_| {}
        )
        .unwrap_err()
        .to_string()
        .contains("2010-01-04")
    );
    options.allow_coverage_lag = true;
    assert!(
        fund_share::fetch(
            &mut empty,
            &data.cache,
            &data.calendar,
            options,
            &mut data.audit,
            |_| {}
        )
        .unwrap_err()
        .to_string()
        .contains("2010-01-04")
    );

    data.seed(
        "fund_share/2010/2010-01-04",
        &fields,
        json!([["510300.SH", "20100104", "1"]]),
    );
    options.allow_coverage_lag = false;
    assert!(
        fund_share::fetch(
            &mut empty,
            &data.cache,
            &data.calendar,
            options,
            &mut data.audit,
            |_| {}
        )
        .unwrap_err()
        .to_string()
        .contains("2010-01-05")
    );
    options.allow_coverage_lag = true;
    fund_share::fetch(
        &mut empty,
        &data.cache,
        &data.calendar,
        options,
        &mut data.audit,
        |_| {},
    )
    .unwrap();
    assert!(
        completed(&data.cache, "fund_share/2010/2010-01-05")
            .unwrap()
            .is_none()
    );
    assert!(data.audit_text().contains("publication_pending"));

    let mut published = client(move |req: &Value| {
        assert_eq!(req["params"]["trade_date"], "20100105");
        Ok(reply(
            200,
            page(
                &fields,
                json!([["510300.SH", "20100105", "2"]]),
                Some(false),
            ),
        ))
    });
    fund_share::fetch(
        &mut published,
        &data.cache,
        &data.calendar,
        options,
        &mut data.audit,
        |_| {},
    )
    .unwrap();
    assert!(
        completed(&data.cache, "fund_share/2010/2010-01-05")
            .unwrap()
            .is_some()
    );
}

#[test]
fn index_weight_keeps_members_across_pages_and_refreshes_partial_years() {
    let mut data = Fixture::new(&["2005-01-31", "2005-02-28", "2006-01-04"]);
    let mut securities = data.store.read_security_info().unwrap();
    securities.push(
        SecurityInfo::stock(
            "600001.SH".parse().unwrap(),
            Board::Main,
            "B",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
    );
    data.store.publish_security_info(&securities).unwrap();
    let options = FetchOptions {
        cutoff: date("2005-01-31"),
        force: false,
        allow_coverage_lag: false,
    };
    let mut partial = client(|_: &Value| Ok(reply(200, page(&[], json!([]), None))));
    index_weight::fetch(&mut partial, &data.cache, options, |_| {}).unwrap();

    let mut full = client(|request: &Value| {
        let params = &request["params"];
        let fields = &["index_code", "con_code", "trade_date", "weight"];
        let rows = if params["index_code"] == "000852.SH" && params["end_date"] == "20051231" {
            match params["offset"].as_u64().unwrap() {
                0 => json!([["000852.SH", "600000.SH", "20050131", "60"]]),
                1 => json!([
                    ["000852.SH", "600001.SH", "20050131", "40"],
                    ["000852.SH", "600000.SH", "20050228", "100"]
                ]),
                3 => json!([]),
                _ => panic!("unexpected offset"),
            }
        } else {
            json!([])
        };
        Ok(reply(200, page(fields, rows, None)))
    });
    let cutoff = date("2006-01-04");
    index_weight::fetch(
        &mut full,
        &data.cache,
        FetchOptions { cutoff, ..options },
        |_| {},
    )
    .unwrap();
    index_weight::build(&data.store, cutoff, &mut data.audit).unwrap();
    let rows = data.store.read_index_weight().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.trade_date, r.security_id.to_string()))
            .collect::<Vec<_>>(),
        [
            (date("2005-01-31"), "600000.SH".into()),
            (date("2005-01-31"), "600001.SH".into()),
            (date("2005-02-28"), "600000.SH".into()),
        ]
    );
}

#[test]
fn rebuilding_weights_from_partial_cache_keeps_published_months() {
    let mut data = Fixture::new(&["2024-01-31", "2024-02-29"]);
    let fields = ["index_code", "con_code", "trade_date", "weight"];
    for day in ["20240131", "20240229"] {
        data.seed(
            "index_weight/000852_SH/2024",
            &fields,
            json!([["000852.SH", "600000.SH", day, "0.10"]]),
        );
        index_weight::build(&data.store, date("2024-02-29"), &mut data.audit).unwrap();
    }
    let rows = data.store.verify_index_weight().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].trade_date, date("2024-01-31"));
    assert_eq!(rows[1].trade_date, date("2024-02-29"));
}
