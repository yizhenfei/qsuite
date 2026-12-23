use std::{fs, process::Command};

use qsuite_core::{Board, CALENDAR_START_DATE, SecurityInfo, TradeDate, TradingCalendar};
use qsuite_ingest::RawCache;
use qsuite_ingest::tushare::{TransportError, TushareClient, TushareResponse, TushareTransport};
use qsuite_store::DataStore;
use serde_json::{Map, Value};

struct DailyBasicSource;

impl TushareTransport for DailyBasicSource {
    fn post(&mut self, _: &Value) -> Result<TushareResponse, TransportError> {
        Ok(TushareResponse {
            status: 200,
            body: br#"{"code":0,"data":{"fields":["ts_code","trade_date","turnover_rate"],"items":[["600000.SH","20100331",0.5807]],"has_more":false}}"#.to_vec(),
        })
    }
}

#[test]
fn explicit_tushare_fetch_requires_token_and_cached_build_is_offline() {
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\nmarket_dir = 'market'\n").unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_qdata"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .env_remove("TUSHARE_TOKEN")
            .output()
            .unwrap()
    };

    for dataset in [
        "daily-basic",
        "margin",
        "moneyflow",
        "financial",
        "forecast",
        "index-weight",
        "events",
        "fund-share",
        "futures",
    ] {
        let output = run(&["fetch", "--only", dataset]);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("set TUSHARE_TOKEN"));
    }

    let store = DataStore::new(home.path().join("market"));
    let date: TradeDate = "2010-03-31".parse().unwrap();
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, date]).unwrap())
        .unwrap();
    let stock = SecurityInfo::stock(
        "600000.SH".parse().unwrap(),
        Board::Main,
        "Stock",
        CALENDAR_START_DATE,
        None,
    )
    .unwrap();
    store.publish_security_info(&[stock]).unwrap();
    let mut client =
        TushareClient::with_transport("private-test-token".into(), 0, 5000, DailyBasicSource)
            .unwrap();
    client
        .fetch_key(
            &RawCache::new(store.raw_dir()),
            "daily_basic/2010/2010-03-31",
            "daily_basic",
            "ts_code,trade_date,turnover_rate",
            Map::new(),
            false,
        )
        .unwrap();

    let build = run(&["build", "--only", "daily-basic", "--until", "2010-03-31"]);
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let rows = store.read_daily_basic_year(2010).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].trade_date, date);

    let verify = run(&["verify", "--only", "daily-basic"]);
    assert!(
        verify.status.success(),
        "{}",
        String::from_utf8_lossy(&verify.stderr)
    );

    let status = run(&["status"]);
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status = String::from_utf8(status.stdout).unwrap();
    assert!(status.contains("daily_basic: partitions=1 row_count=1 latest_trade_date=2010-03-31"));
    assert!(status.contains("payloads=1 meta=1"));
}

#[test]
fn phase2_offline_build_verify_and_status_cover_every_table() {
    use qsuite_core::SettlementCycle;
    use serde_json::json;

    struct Source(Vec<u8>);

    impl TushareTransport for Source {
        fn post(&mut self, _: &Value) -> Result<TushareResponse, TransportError> {
            Ok(TushareResponse {
                status: 200,
                body: self.0.clone(),
            })
        }
    }

    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\nmarket_dir = 'market'\n").unwrap();
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_qdata"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .env_remove("TUSHARE_TOKEN")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };

    let store = DataStore::new(home.path().join("market"));
    let cutoff = "2014-01-03";
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, cutoff.parse().unwrap()]).unwrap(),
        )
        .unwrap();
    let stock = SecurityInfo::stock(
        "600000.SH".parse().unwrap(),
        Board::Main,
        "Stock",
        CALENDAR_START_DATE,
        None,
    )
    .unwrap();
    let etf = SecurityInfo::etf(
        "510300.SH".parse().unwrap(),
        "ETF",
        CALENDAR_START_DATE,
        None,
        SettlementCycle::TPlus1,
    )
    .unwrap();
    store.publish_security_info(&[etf, stock]).unwrap();

    let cache = RawCache::new(store.raw_dir());
    for (key, fields, row) in [
        (
            "forecast_vip/20131231",
            "ts_code,end_date,ann_date,type",
            json!(["600000.SH", "20131231", "20140103", "预增"]),
        ),
        (
            "express_vip/20131231",
            "ts_code,end_date,ann_date,revenue",
            json!(["600000.SH", "20131231", "20140103", "100"]),
        ),
        (
            "index_weight/000300_SH/2014",
            "index_code,con_code,trade_date,weight",
            json!(["000300.SH", "600000.SH", "20140103", "10"]),
        ),
        (
            "share_float/2014-01",
            "ts_code,ann_date,float_date,float_share,holder_name,share_type",
            json!(["600000.SH", "20140103", "20140131", "10", "A", "X"]),
        ),
        (
            "stk_holdertrade/2014-01",
            "ts_code,ann_date,in_de,holder_type,change_vol",
            json!(["600000.SH", "20140103", "IN", "G", "10"]),
        ),
        (
            "repurchase/2014",
            "ts_code,ann_date,proc,vol",
            json!(["600000.SH", "20140103", "实施", "10"]),
        ),
        (
            "pledge_stat/2014/2014-01-03",
            "ts_code,end_date,pledge_count,unrest_pledge,rest_pledge,total_share,pledge_ratio",
            json!(["600000.SH", "20140103", 1, "1", "2", "3", "10"]),
        ),
        (
            "stk_holdernumber/2014-01",
            "ts_code,ann_date,end_date,holder_num",
            json!(["600000.SH", "20140103", "20131231", 10]),
        ),
        (
            "fund_share/2014/2014-01-03",
            "ts_code,trade_date,fd_share",
            json!(["510300.SH", "20140103", "1"]),
        ),
        (
            "futures/fut_basic",
            "ts_code,symbol,exchange,name,fut_code,multiplier,trade_unit,per_unit,quote_unit,list_date,delist_date,last_ddate",
            json!([
                "IF1403.CFX",
                "IF1403",
                "CFFEX",
                "沪深300股指1403",
                "IF",
                300,
                "指数点",
                300,
                "指数点",
                "20130722",
                "20140321",
                "20140321"
            ]),
        ),
        (
            "futures/fut_daily/2014-01-h1",
            "ts_code,trade_date,pre_close,pre_settle,open,high,low,close,settle,vol,amount,oi",
            json!([
                "IF1403.CFX",
                "20140103",
                2300.0,
                2300.0,
                2305.0,
                2320.0,
                2295.0,
                2310.0,
                2308.2,
                1000,
                69246.0,
                5000
            ]),
        ),
        (
            "futures/fut_mapping/IF/2014",
            "ts_code,trade_date,mapping_ts_code",
            json!(["IF.CFX", "20140103", "IF1403.CFX"]),
        ),
    ] {
        let response = json!({
            "code": 0,
            "data": {"fields": fields.split(',').collect::<Vec<_>>(), "items": [row], "has_more": false},
        });
        let source = Source(serde_json::to_vec(&response).unwrap());
        let mut client =
            TushareClient::with_transport("offline-test-token".into(), 0, 5000, source).unwrap();
        let api_name = if key.starts_with("futures/") {
            key.split('/').nth(1).unwrap()
        } else {
            key.split('/').next().unwrap()
        };
        client
            .fetch_key(&cache, key, api_name, fields, Map::new(), true)
            .unwrap();
    }

    let groups: [(&str, &[&str]); 5] = [
        ("forecast", &["forecast", "express"]),
        ("index-weight", &["index_weight"]),
        (
            "events",
            &[
                "share_float",
                "holder_trade",
                "repurchase",
                "pledge_stat",
                "holder_number",
            ],
        ),
        ("fund-share", &["fund_share"]),
        (
            "futures",
            &["future_contract", "future_daily_bar", "future_dominant"],
        ),
    ];
    for (group, tables) in groups {
        let build = run(&["build", "--only", group, "--until", cutoff]);
        assert!(build.contains(&format!("[build] {group} done (rows={})", tables.len())));
        let verify = run(&["verify", "--only", group]);
        for table in tables {
            assert!(verify.contains(&format!("[verify] {table} ok (rows=1)")));
        }
    }
    let status = run(&["status"]);
    for (table, dates) in [
        (
            "forecast",
            "latest_end_date=2013-12-31 latest_ann_date=2014-01-03",
        ),
        (
            "express",
            "latest_end_date=2013-12-31 latest_ann_date=2014-01-03",
        ),
        ("index_weight", "latest_trade_date=2014-01-03"),
        (
            "share_float",
            "latest_float_date=2014-01-31 latest_ann_date=2014-01-03",
        ),
        ("holder_trade", "latest_ann_date=2014-01-03"),
        ("repurchase", "latest_ann_date=2014-01-03"),
        ("pledge_stat", "latest_end_date=2014-01-03"),
        (
            "holder_number",
            "latest_end_date=2013-12-31 latest_ann_date=2014-01-03",
        ),
        ("fund_share", "latest_trade_date=2014-01-03"),
        ("future_daily_bar", "latest_trade_date=2014-01-03"),
    ] {
        assert!(
            status.contains(&format!("{table}: partitions=1 row_count=1 {dates}")),
            "{status}"
        );
    }
}

#[test]
fn offline_build_preserves_published_daily_basic_when_cache_is_empty_or_incomplete() {
    use serde_json::json;

    struct DateSource(String);

    impl TushareTransport for DateSource {
        fn post(&mut self, _: &Value) -> Result<TushareResponse, TransportError> {
            let body = json!({
                "code": 0,
                "data": {
                    "fields": ["ts_code", "trade_date", "turnover_rate"],
                    "items": [["600000.SH", self.0, 0.5807]],
                    "has_more": false
                }
            });
            Ok(TushareResponse {
                status: 200,
                body: serde_json::to_vec(&body).unwrap(),
            })
        }
    }

    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\nmarket_dir = 'market'\n").unwrap();
    let run_with_token = |args: &[&str], token: Option<&str>| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_qdata"));
        cmd.arg("--config").arg(&config).args(args);
        match token {
            Some(tok) => {
                cmd.env("TUSHARE_TOKEN", tok);
            }
            None => {
                cmd.env_remove("TUSHARE_TOKEN");
            }
        }
        cmd.output().unwrap()
    };

    let store = DataStore::new(home.path().join("market"));
    let trade_dates: Vec<TradeDate> = [
        "2010-04-01",
        "2010-04-02",
        "2010-04-06",
        "2010-04-07",
        "2010-04-08",
        "2010-04-09",
        "2010-04-12",
        "2010-04-13",
        "2010-04-14",
        "2010-04-15",
    ]
    .into_iter()
    .map(|d| d.parse().unwrap())
    .collect();
    let mut cal_dates = vec![CALENDAR_START_DATE];
    cal_dates.extend_from_slice(&trade_dates);
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_dates).unwrap())
        .unwrap();
    let stock = SecurityInfo::stock(
        "600000.SH".parse().unwrap(),
        Board::Main,
        "Stock",
        CALENDAR_START_DATE,
        None,
    )
    .unwrap();
    store.publish_security_info(&[stock]).unwrap();

    let cache = RawCache::new(store.raw_dir());
    for d in &trade_dates {
        let compact = d.to_string().replace('-', "");
        let mut client =
            TushareClient::with_transport("offline-test".into(), 0, 5000, DateSource(compact))
                .unwrap();
        client
            .fetch_key(
                &cache,
                &format!("daily_basic/2010/{d}"),
                "daily_basic",
                "ts_code,trade_date,turnover_rate",
                Map::new(),
                false,
            )
            .unwrap();
    }

    let ok = run_with_token(
        &["build", "--only", "daily-basic", "--until", "2010-04-15"],
        None,
    );
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    assert!(
        run_with_token(&["verify", "--only", "daily-basic"], None)
            .status
            .success()
    );
    let manifest_before = store.read_manifest().unwrap();
    assert_eq!(
        manifest_before
            .tables
            .daily_basic
            .as_ref()
            .unwrap()
            .row_count,
        10
    );

    let raw_backup = home.path().join("raw_backup");
    fs::rename(store.raw_dir(), &raw_backup).unwrap();
    for token in [None, Some("offline-dummy")] {
        let failed = run_with_token(
            &["build", "--only", "daily-basic", "--until", "2010-04-15"],
            token,
        );
        assert!(
            !failed.status.success(),
            "expected failure for token={token:?}"
        );
        let stderr = String::from_utf8_lossy(&failed.stderr);
        assert!(
            stderr.contains("no completed daily-basic cache"),
            "{stderr}"
        );
        assert_eq!(
            store.read_manifest().unwrap().tables.daily_basic,
            manifest_before.tables.daily_basic
        );
        assert!(
            run_with_token(&["verify", "--only", "daily-basic"], None)
                .status
                .success()
        );
    }

    fs::rename(&raw_backup, store.raw_dir()).unwrap();
    let missing_done = store
        .raw_dir()
        .join("tushare/daily_basic/2010/2010-04-09.done.json");
    fs::remove_file(&missing_done).unwrap();
    for token in [None, Some("offline-dummy")] {
        let failed = run_with_token(
            &["build", "--only", "daily-basic", "--until", "2010-04-15"],
            token,
        );
        assert!(
            !failed.status.success(),
            "expected missing-day failure for token={token:?}"
        );
        let stderr = String::from_utf8_lossy(&failed.stderr);
        assert!(
            stderr.contains("missing completed daily_basic cache for 2010-04-09"),
            "{stderr}"
        );
        assert_eq!(
            store.read_manifest().unwrap().tables.daily_basic,
            manifest_before.tables.daily_basic
        );
        assert!(
            run_with_token(&["verify", "--only", "daily-basic"], None)
                .status
                .success()
        );
    }
}
