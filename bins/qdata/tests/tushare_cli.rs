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

    for dataset in ["daily-basic", "margin", "moneyflow", "financial"] {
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
