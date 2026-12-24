use std::collections::BTreeMap;

use qsuite_core::{
    CALENDAR_START_DATE, Decimal, FutureContract, FutureContractId, FutureDailyBar, FutureDominant,
    FutureProduct, TradeDate, TradingCalendar,
};
use qsuite_store::{
    DataStore, VerifyOptions, validate_future_contract_table, validate_future_daily_bar_partition,
    validate_future_daily_bar_table, validate_future_dominant_table,
};

fn sample_contract(code: &str, list: &str, delist: &str) -> FutureContract {
    let contract_id: FutureContractId = code.parse().unwrap();
    let product = contract_id.product();
    let delist_date: TradeDate = delist.parse().unwrap();
    FutureContract {
        contract_id,
        product,
        underlying_index: product.underlying_index(),
        name: format!("Test {code}"),
        multiplier: product.default_multiplier(),
        tick_size: product.default_tick_size(),
        list_date: list.parse().unwrap(),
        delist_date,
        last_delivery_date: delist_date,
    }
}

fn sample_bar(code: &str, date: &str, price: &str) -> FutureDailyBar {
    let p: Decimal = price.parse().unwrap();
    FutureDailyBar {
        contract_id: code.parse().unwrap(),
        trade_date: date.parse().unwrap(),
        pre_close: p,
        pre_settle: p,
        open: p,
        high: p,
        low: p,
        close: p,
        settle: p,
        volume: 1000,
        amount: Decimal::from(10_000_000),
        open_interest: 5000,
        limit_up: p * Decimal::from(2),
        limit_down: p / Decimal::from(2),
    }
}

#[test]
fn publish_read_range_and_verify_futures_tables() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let d1: TradeDate = "2024-01-02".parse().unwrap();
    let d2: TradeDate = "2024-01-03".parse().unwrap();
    let d3: TradeDate = "2025-01-02".parse().unwrap();
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, d1, d2, d3]).unwrap(),
        )
        .unwrap();

    let contracts = vec![
        sample_contract("IF2403.CCFX", "2023-07-24", "2024-03-15"),
        sample_contract("IM2503.CCFX", "2024-07-22", "2025-03-21"),
        sample_contract("TS2403.CCFX", "2023-06-12", "2024-03-08"),
        sample_contract("T2503.CCFX", "2024-06-17", "2025-03-14"),
    ];
    store.publish_future_contract(&contracts).unwrap();

    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            sample_bar("IF2403.CCFX", "2024-01-02", "3400.2000"),
            sample_bar("TS2403.CCFX", "2024-01-02", "101.2340"),
            sample_bar("IF2403.CCFX", "2024-01-03", "3410.4000"),
            sample_bar("TS2403.CCFX", "2024-01-03", "101.2500"),
        ],
    );
    bars.insert(
        2025,
        vec![
            sample_bar("IM2503.CCFX", "2025-01-02", "5800.0000"),
            sample_bar("T2503.CCFX", "2025-01-02", "108.4550"),
        ],
    );
    store.publish_future_daily_bar(&bars).unwrap();

    let dominant = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d1,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d2,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Im,
            trade_date: d3,
            dominant_contract_id: "IM2503.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Ts,
            trade_date: d1,
            dominant_contract_id: "TS2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Ts,
            trade_date: d2,
            dominant_contract_id: "TS2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::T,
            trade_date: d3,
            dominant_contract_id: "T2503.CCFX".parse().unwrap(),
        },
    ];
    store.publish_future_dominant(&dominant).unwrap();

    let read_contracts = store.read_future_contract().unwrap();
    assert_eq!(read_contracts, contracts);
    assert_eq!(read_contracts[2].underlying_index, None);
    assert_eq!(read_contracts[3].underlying_index, None);
    assert_eq!(store.read_future_daily_bar_year(2024).unwrap().len(), 4);
    assert_eq!(
        store.read_future_daily_bar_range(2024, 2025).unwrap().len(),
        6
    );
    assert_eq!(store.read_future_dominant().unwrap(), dominant);

    let report = store
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    let future_issues: Vec<_> = report
        .issues
        .iter()
        .filter(|i| i.table.starts_with("future_"))
        .collect();
    assert!(future_issues.is_empty(), "{future_issues:?}");

    // Manifest references all 3 tables (1 contract + 1 dominant + 2 yearly bar partitions).
    let manifest = store.read_manifest().unwrap();
    let refs = manifest.referenced_paths();
    assert!(refs.iter().any(|p| p.contains("future_contract")));
    assert!(refs.iter().any(|p| p.contains("future_dominant")));
    assert_eq!(
        refs.iter()
            .filter(|p| p.contains("future_daily_bar"))
            .count(),
        2
    );

    // Missing dominant day triggers coverage issue unless allow_coverage_lag is true.
    store.publish_future_dominant(&dominant[..1]).unwrap();
    let gap = store
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        gap.issues
            .iter()
            .any(|i| i.table == "future_dominant" && i.key == "coverage")
    );
    let lag_ok = store
        .verify_all_report_with_options(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
    let lag_future_issues: Vec<_> = lag_ok
        .issues
        .iter()
        .filter(|i| i.table.starts_with("future_"))
        .collect();
    assert!(lag_future_issues.is_empty(), "{lag_future_issues:?}");

    // Dominant referencing a date without a bar fails references check.
    let bad_dom = vec![FutureDominant {
        product: FutureProduct::If,
        trade_date: d3,
        dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
    }];
    store.publish_future_dominant(&bad_dom).unwrap();
    let bad = store
        .verify_all_report_with_options(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
    assert!(
        bad.issues
            .iter()
            .any(|i| i.table == "future_dominant" && i.key == "references")
    );
}

#[test]
fn validators_reject_malformed_futures_rows() {
    let c = sample_contract("IF2403.CCFX", "2023-07-24", "2024-03-15");
    assert!(validate_future_contract_table(&[c.clone(), c.clone()]).is_err());

    let mut bad_c = c.clone();
    bad_c.multiplier = 0;
    assert!(validate_future_contract_table(&[bad_c]).is_err());

    let mut bad_c2 = c.clone();
    bad_c2.product = FutureProduct::Ic;
    assert!(validate_future_contract_table(&[bad_c2]).is_err());

    let mut bad_c3 = c.clone();
    bad_c3.underlying_index = Some("000905.SH".parse().unwrap());
    assert!(validate_future_contract_table(&[bad_c3]).is_err());

    let mut bad_c3_none = c.clone();
    bad_c3_none.underlying_index = None;
    assert!(validate_future_contract_table(&[bad_c3_none]).is_err());

    let mut bad_treasury = sample_contract("T2403.CCFX", "2023-06-19", "2024-03-08");
    bad_treasury.underlying_index = Some("000300.SH".parse().unwrap());
    assert!(validate_future_contract_table(&[bad_treasury]).is_err());

    let mut bad_c4 = c.clone();
    bad_c4.name = "   ".into();
    assert!(validate_future_contract_table(&[bad_c4]).is_err());

    let mut bad_c5 = c.clone();
    bad_c5.tick_size = Decimal::ZERO;
    assert!(validate_future_contract_table(&[bad_c5]).is_err());

    let mut bad_c6 = c.clone();
    bad_c6.list_date = "2024-04-01".parse().unwrap();
    assert!(validate_future_contract_table(&[bad_c6]).is_err());

    let b = sample_bar("IF2403.CCFX", "2024-01-02", "3400.2000");
    assert!(validate_future_daily_bar_table(&[b.clone(), b.clone()]).is_err());
    assert!(validate_future_daily_bar_partition(2025, std::slice::from_ref(&b)).is_err());

    let mut bad_b = b.clone();
    bad_b.high = Decimal::from(3000);
    assert!(validate_future_daily_bar_table(&[bad_b]).is_err());

    let mut bad_b2 = b.clone();
    bad_b2.volume = -1;
    assert!(validate_future_daily_bar_table(&[bad_b2]).is_err());

    let mut bad_b3 = b.clone();
    bad_b3.limit_up = Decimal::from(3000);
    assert!(validate_future_daily_bar_table(&[bad_b3]).is_err());

    let mut bad_b4 = b.clone();
    bad_b4.close = Decimal::ZERO;
    assert!(validate_future_daily_bar_table(&[bad_b4]).is_err());

    let mut bad_b5 = b.clone();
    bad_b5.limit_down = Decimal::from(3500);
    assert!(validate_future_daily_bar_table(&[bad_b5]).is_err());

    let mut bad_b6 = b.clone();
    bad_b6.amount = Decimal::from(-1);
    assert!(validate_future_daily_bar_table(&[bad_b6]).is_err());

    let mut bad_b7 = b;
    bad_b7.open_interest = -1;
    assert!(validate_future_daily_bar_table(&[bad_b7]).is_err());

    let bad_dom = FutureDominant {
        product: FutureProduct::Ic,
        trade_date: "2024-01-02".parse().unwrap(),
        dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
    };
    assert!(validate_future_dominant_table(&[bad_dom]).is_err());
}

#[test]
fn verify_futures_catches_missing_contract_and_bad_references() {
    let d1: TradeDate = "2024-01-02".parse().unwrap();
    let d_non_trade: TradeDate = "2024-01-06".parse().unwrap();
    let d_future: TradeDate = "2024-02-01".parse().unwrap();

    // Missing future_contract when daily bars exist.
    let dir1 = tempfile::tempdir().unwrap();
    let store1 = DataStore::new(dir1.path());
    store1
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d1]).unwrap())
        .unwrap();
    let mut bars1 = BTreeMap::new();
    bars1.insert(
        2024,
        vec![sample_bar("IF2403.CCFX", "2024-01-02", "3400.2000")],
    );
    store1.publish_future_daily_bar(&bars1).unwrap();
    let rep1 = store1
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        rep1.issues
            .iter()
            .any(|i| i.table == "future_contract" && i.key == "required")
    );

    // Bar referencing unknown contract and dominant referencing non-trading / post-latest dates.
    let dir2 = tempfile::tempdir().unwrap();
    let store2 = DataStore::new(dir2.path());
    store2
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d1]).unwrap())
        .unwrap();
    store2
        .publish_future_contract(&[sample_contract("IF2403.CCFX", "2023-07-24", "2024-03-15")])
        .unwrap();
    let mut bars2 = BTreeMap::new();
    bars2.insert(
        2024,
        vec![sample_bar("IC2403.CCFX", "2024-01-02", "5200.0000")],
    );
    store2.publish_future_daily_bar(&bars2).unwrap();
    store2
        .publish_future_dominant(&[FutureDominant {
            product: FutureProduct::If,
            trade_date: d_non_trade,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        }])
        .unwrap();
    let rep2 = store2
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        rep2.issues
            .iter()
            .any(|i| i.table == "future_daily_bar" && i.key == "references")
    );
    assert!(
        rep2.issues
            .iter()
            .any(|i| i.table == "future_dominant" && i.key == "references")
    );

    // Dominant exceeding latest_trade_date.
    store2
        .publish_future_dominant(&[FutureDominant {
            product: FutureProduct::If,
            trade_date: d_future,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        }])
        .unwrap();
    let rep3 = store2
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        rep3.issues
            .iter()
            .any(|i| i.table == "future_dominant" && i.detail.contains("exceeds"))
    );

    // Bar outside contract [list_date, delist_date].
    let mut bars3 = BTreeMap::new();
    bars3.insert(
        2024,
        vec![sample_bar("IF2403.CCFX", "2024-01-02", "3400.2000")],
    );
    store2
        .publish_future_contract(&[sample_contract("IF2403.CCFX", "2024-01-10", "2024-03-15")])
        .unwrap();
    store2.publish_future_daily_bar(&bars3).unwrap();
    let rep4 = store2
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        rep4.issues
            .iter()
            .any(|i| i.table == "future_daily_bar" && i.detail.contains("outside"))
    );

    // Unknown dominant contract.
    store2
        .publish_future_dominant(&[FutureDominant {
            product: FutureProduct::Ic,
            trade_date: d1,
            dominant_contract_id: "IC2403.CCFX".parse().unwrap(),
        }])
        .unwrap();
    let rep5 = store2
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        rep5.issues
            .iter()
            .any(|i| i.table == "future_dominant" && i.detail.contains("unknown contract"))
    );
}

#[test]
fn verify_futures_catches_missing_daily_bar_on_delist_date() {
    let d1: TradeDate = "2019-01-17".parse().unwrap();
    let d2: TradeDate = "2019-01-18".parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d1, d2]).unwrap())
        .unwrap();
    store
        .publish_future_contract(&[sample_contract("IC1901.CCFX", "2018-11-19", "2019-01-18")])
        .unwrap();
    let mut bars = BTreeMap::new();
    bars.insert(
        2019,
        vec![sample_bar("IC1901.CCFX", "2019-01-17", "4314.4000")],
    );
    store.publish_future_daily_bar(&bars).unwrap();

    let strict = store
        .verify_all_report_with_options(VerifyOptions::default())
        .unwrap();
    assert!(
        strict
            .issues
            .iter()
            .any(|i| i.table == "future_daily_bar" && i.key == "coverage"),
        "{:?}",
        strict.issues
    );

    let lag_ok = store
        .verify_all_report_with_options(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
    assert!(
        !lag_ok
            .issues
            .iter()
            .any(|i| i.table == "future_daily_bar" && i.key == "coverage"),
        "{:?}",
        lag_ok.issues
    );
}
