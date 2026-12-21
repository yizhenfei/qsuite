#[path = "support/full_snapshot.rs"]
mod fixture;

#[test]
fn full_snapshot_invariants() {
    for &(case, expected) in fixture::CASES {
        let dir = tempfile::tempdir().unwrap();
        let result = fixture::snapshot(dir.path(), case).verify_all();
        if case == "healthy" {
            let report = result.unwrap();
            assert_eq!(report.tables.len(), 8);
            assert!(report.issues.is_empty());
        } else {
            let message = result.unwrap_err().to_string();
            assert!(
                message.to_lowercase().contains(&expected.to_lowercase()),
                "{case}: {message}"
            );
        }
    }
}

#[test]
fn verifies_optional_share_capital() {
    use qsuite_core::ShareCapital;
    use qsuite_store::{StoreError, hash_and_size_file, write_share_capital_parquet};
    use std::{fs, time::Duration};

    let dir = tempfile::tempdir().unwrap();
    let store = fixture::snapshot(dir.path(), "healthy");
    let previous = store.read_manifest().unwrap();
    assert!(matches!(
        store.read_share_capital(),
        Err(StoreError::InvariantViolation(message)) if message == "share_capital missing from manifest"
    ));
    let row = ShareCapital {
        security_id: "600000.SH".parse().unwrap(),
        change_date: previous.latest_trade_date().unwrap(),
        total_shares: 4_000_000_000,
        circulating_shares: 2_000_000_000,
    };
    let future = ShareCapital {
        change_date: row.change_date.next_day().unwrap(),
        ..row.clone()
    };
    assert!(store.publish_share_capital(&[future]).is_err());
    assert_eq!(store.read_manifest().unwrap(), previous);
    let rows = [row];
    let mut manifest = store.publish_share_capital(&rows).unwrap();
    assert_eq!(store.read_share_capital().unwrap(), rows);
    assert_eq!(store.verify_share_capital().unwrap(), rows);
    let report = store.verify_all().unwrap();
    assert!(report.tables.iter().any(|table| {
        table.name == "share_capital" && table.row_count == 1 && table.partitions == 1
    }));

    let entry = manifest.tables.share_capital.as_mut().unwrap();
    let path = dir.path().join(&entry.path);
    qsuite_store::gc_unreferenced_parquet(store.root(), 5, Duration::ZERO).unwrap();
    let original = fs::read(&path).unwrap();
    fs::write(&path, []).unwrap();
    assert!(matches!(
        store.verify_all(),
        Err(StoreError::IntegrityMismatch { detail, .. }) if detail.contains("byte_size")
    ));
    let mut corrupted = original.clone();
    corrupted[0] ^= 1;
    fs::write(&path, corrupted).unwrap();
    assert!(matches!(
        store.verify_all(),
        Err(StoreError::IntegrityMismatch { detail, .. }) if detail.contains("sha256")
    ));
    fs::write(&path, original).unwrap();

    entry.row_count = 2;
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].table, "share_capital");
    assert_eq!(issues[0].rule, "row_count");

    let non_stock = ShareCapital {
        security_id: "510300.SH".parse().unwrap(),
        ..rows[0].clone()
    };
    write_share_capital_parquet(&path, &[non_stock]).unwrap();
    let entry = manifest.tables.share_capital.as_mut().unwrap();
    (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
    entry.row_count = 1;
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].table, "share_capital");
    assert_eq!(issues[0].key, "references");
    assert_eq!(issues[0].rule, "validation");
    assert!(issues[0].detail.contains("510300.SH"));
}

#[test]
fn snapshot_verifies_normal_s_stock_limits_from_2007_01_08() {
    use qsuite_core::*;
    use qsuite_store::{DataStore, SnapshotTables};

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let before = "2007-01-05".parse().unwrap();
    let effective = "2007-01-08".parse().unwrap();
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, before, effective]).unwrap();
    let id = "000001.SZ".parse().unwrap();
    let securities = [SecurityInfo::stock(id, Board::Main, "fixture", before, None).unwrap()];
    let industry = [SecurityIndustry {
        security_id: id,
        in_date: before,
        out_date: None,
        sector: "金融".into(),
        industry: "银行".into(),
        subindustry: "银行".into(),
    }];
    let bar = |date, up, down| DailyBar {
        security_id: id,
        trade_date: date,
        pre_close: Decimal::TEN,
        open: Decimal::TEN,
        high: Decimal::TEN,
        low: Decimal::TEN,
        close: Decimal::TEN,
        volume: 100,
        amount: 1000.into(),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: true,
        limit_up: Decimal::new(up, 1),
        limit_down: Decimal::new(down, 1),
    };
    let previous = store.publish_trading_calendar(&calendar).unwrap();
    let publish = |previous, rows| {
        store.publish_snapshot(
            previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: None,
                industry: Some(&industry),
                actions: &[],
                bars_by_year: &[(2007, rows)].into(),
            },
            true,
        )
    };
    let five_pct = bar(effective, 105, 95);
    let manifest = publish(&previous, vec![bar(before, 110, 90), five_pct.clone()]).unwrap();
    store.verify_all().unwrap();
    let error = publish(&manifest, vec![bar(before, 105, 95), five_pct]).unwrap_err();
    assert!(error.to_string().contains("price_limit_rule"));
}

#[test]
fn csi300_daily_membership_bounds() {
    use qsuite_core::IndexConstituent;
    use qsuite_store::{hash_and_size_file, write_index_constituent_parquet};

    let dir = tempfile::tempdir().unwrap();
    let store = fixture::snapshot(dir.path(), "counts");
    // 300 on Dec 16, then 299 from the first removal through the calendar end.
    store.verify_all().unwrap();
    let mut members = store.read_index_constituent().unwrap();
    let start = "1996-12-16".parse().unwrap();
    let ex = "1996-12-17".parse().unwrap();
    let index = "000300.SH".parse().unwrap();
    members[0].out_date = Some(ex);
    members.insert(
        0,
        IndexConstituent::new(index, "600000.SH".parse().unwrap(), start, Some(ex)).unwrap(),
    );
    let mut manifest = store.read_manifest().unwrap();
    let entry = manifest.tables.index_constituent.as_mut().unwrap();
    let path = dir.path().join(&entry.path);
    write_index_constituent_parquet(&path, &members).unwrap();
    (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
    entry.row_count = members.len() as u64;
    std::fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 3, "{issues:?}");
    for (issue, (date, count)) in issues.iter().zip([
        ("1996-12-16", 301),
        ("1996-12-17", 298),
        ("1996-12-18", 298),
    ]) {
        assert_eq!(issue.table, "index_constituent");
        assert_eq!(issue.rule, "constituent_count");
        assert_eq!(issue.key, format!("000300.SH {date}"));
        assert_eq!(
            issue.detail,
            format!("expected 299..=300 active constituents, found {count}")
        );
    }
}

#[test]
fn failed_joint_check_preserves_published_manifest() {
    use qsuite_store::SnapshotTables;
    let dir = tempfile::tempdir().unwrap();
    let store = fixture::snapshot(dir.path(), "healthy");
    let previous = store.read_manifest().unwrap();
    let calendar = store.read_trading_calendar().unwrap();
    let securities = store.read_security_info().unwrap();
    let members = store.read_index_constituent().unwrap();
    let index = store.read_index_daily_bar().unwrap();
    let industry = store.read_security_industry().unwrap();
    let mut bars = store.read_daily_bar_year(1996).unwrap();
    bars.pop();
    let error = store
        .publish_snapshot(
            &previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: Some((&index, &members)),
                industry: Some(&industry),
                actions: &[],
                bars_by_year: &[(1996, bars)].into(),
            },
            true,
        )
        .unwrap_err();
    assert!(error.to_string().contains("missing_bar"));
    assert_eq!(store.read_manifest().unwrap(), previous);
    store.verify_all().unwrap();
}

#[test]
fn five_action_kinds_verify_reference_and_factor_invariants() {
    use qsuite_core::*;
    use qsuite_store::{
        DataStore, SnapshotTables, hash_and_size_file, write_corporate_action_parquet,
    };
    use std::collections::BTreeMap;

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let d0: TradeDate = "2020-06-01".parse().unwrap();
    let d1: TradeDate = "2020-06-02".parse().unwrap();
    let d2: TradeDate = "2020-06-03".parse().unwrap();
    let d3: TradeDate = "2020-06-04".parse().unwrap();
    let cal = TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1, d2, d3]).unwrap();
    let stock: SecurityId = "600000.SH".parse().unwrap();
    let etf: SecurityId = "510300.SH".parse().unwrap();
    let secs = vec![
        SecurityInfo::etf(etf, "ETF", d0, None, SettlementCycle::TPlus1).unwrap(),
        SecurityInfo::stock(stock, Board::Main, "股票", d0, None).unwrap(),
    ];
    let mk_bar = |id: SecurityId, date, pre: &str, close: &str, pct: i64, tick: Decimal| {
        let pre: Decimal = pre.parse().unwrap();
        let close: Decimal = close.parse().unwrap();
        let p = Decimal::new(pct, 2);
        DailyBar {
            security_id: id,
            trade_date: date,
            pre_close: pre,
            open: close,
            high: close,
            low: close,
            close,
            volume: 1000,
            amount: close * Decimal::from(1000),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            has_price_limit: true,
            limit_up: round_to_tick_half_up(pre * (Decimal::ONE + p), tick).unwrap(),
            limit_down: round_to_tick_half_up(pre * (Decimal::ONE - p), tick).unwrap(),
        }
    };
    let s_tick = Decimal::new(1, 2);
    let e_tick = Decimal::new(1, 3);
    // Stock: d0 close=10.00 -> d1 RightsIssue (10配2.5 @ 6.00 => pre_close=9.20, close=9.20)
    //        -> d2 Restructuring (zero shareholder grant, pre_close=8.00, close=8.00)
    //        -> d3 ShareReform (natural ex-right 10送3: pre_close=8.00 == prev, close=8.00)
    // ETF:   d0 close=2.000 -> d1 EtfSplit (1拆2 => pre_close=1.000) -> d2..d3 1.000
    let mut bars = vec![
        mk_bar(etf, d0, "2.000", "2.000", 10, e_tick),
        mk_bar(etf, d1, "1.000", "1.000", 10, e_tick),
        mk_bar(etf, d2, "1.000", "1.000", 10, e_tick),
        mk_bar(etf, d3, "1.000", "1.000", 10, e_tick),
        mk_bar(stock, d0, "10.00", "10.00", 10, s_tick),
        mk_bar(stock, d1, "9.20", "9.20", 10, s_tick),
        mk_bar(stock, d2, "8.00", "8.00", 10, s_tick),
        mk_bar(stock, d3, "8.00", "8.00", 10, s_tick),
    ];
    bars.sort_by_key(|b| (b.security_id, b.trade_date));

    let f1 = mul_div_round_half_up(Decimal::ONE, 10.into(), "9.20".parse().unwrap(), 10).unwrap();
    let f2 = mul_div_round_half_up(f1, "9.20".parse().unwrap(), 8.into(), 10).unwrap();
    let f3 = mul_div_round_half_up(f2, "1.3".parse().unwrap(), Decimal::ONE, 10).unwrap();

    let mut actions = vec![
        CorporateAction {
            security_id: etf,
            ex_date: d1,
            action_kind: ActionKind::EtfSplit,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: 2.into(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: 2.into(),
        },
        CorporateAction {
            security_id: stock,
            ex_date: d1,
            action_kind: ActionKind::RightsIssue,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: "0.25".parse().unwrap(),
            rights_price: 6.into(),
            cum_adj_factor: f1,
        },
        CorporateAction {
            security_id: stock,
            ex_date: d2,
            action_kind: ActionKind::Restructuring,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: f2,
        },
        CorporateAction {
            security_id: stock,
            ex_date: d3,
            action_kind: ActionKind::ShareReform,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: "1.3".parse().unwrap(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: f3,
        },
    ];
    actions.sort_by_key(|a| (a.security_id, a.ex_date));

    let prev = store.publish_trading_calendar(&cal).unwrap();
    let industry = [SecurityIndustry {
        security_id: stock,
        in_date: d0,
        out_date: None,
        sector: "银行".into(),
        industry: "国有大型银行".into(),
        subindustry: "国有大型银行".into(),
    }];
    store
        .publish_snapshot(
            &prev,
            SnapshotTables {
                calendar: &cal,
                securities: &secs,
                index: None,
                industry: Some(&industry),
                actions: &actions,
                bars_by_year: &BTreeMap::from([(2020, bars)]),
            },
            true,
        )
        .unwrap();
    store.verify_all().unwrap();

    // Corrupting pure rights share_multiplier or placing Restructuring on non-gap day fails verify
    let mut bad_actions = actions.clone();
    bad_actions[1].share_multiplier = "1.25".parse().unwrap();
    let mut m = store.read_manifest().unwrap();
    let entry = m.tables.corporate_action.as_mut().unwrap();
    let path = dir.path().join(&entry.path);
    write_corporate_action_parquet(&path, &bad_actions).unwrap();
    (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
    std::fs::write(store.manifest_path(), serde_json::to_vec(&m).unwrap()).unwrap();
    let report = store.verify_all_report().unwrap();
    assert!(
        report
            .issues
            .iter()
            .any(|i| i.table == "corporate_action" && i.rule == "reference_price"),
        "{:?}",
        report.issues
    );
}

#[test]
fn exchange_reference_price_reset_in_snapshot_verification() {
    use qsuite_core::*;
    use qsuite_store::{DataStore, SnapshotTables, hash_and_size_file};
    use std::{collections::BTreeMap, fs};

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let prior = "2014-06-12".parse().unwrap();
    let suspended = "2014-06-13".parse().unwrap();
    let reset = "2014-06-16".parse().unwrap();
    let next = "2014-06-17".parse().unwrap();
    let calendar =
        TradingCalendar::new(vec![CALENDAR_START_DATE, prior, suspended, reset, next]).unwrap();
    let id = "600401.SH".parse().unwrap();
    let securities = [SecurityInfo::stock(id, Board::Main, "fixture", prior, None).unwrap()];
    let industry = [SecurityIndustry {
        security_id: id,
        in_date: prior,
        out_date: None,
        sector: "工业".into(),
        industry: "电气设备".into(),
        subindustry: "电气设备".into(),
    }];
    let bar = |trade_date, pre: i64, close: i64, trade_status| {
        let pre_close = Decimal::new(pre, 2);
        let close = Decimal::new(close, 2);
        let volume = if trade_status == TradeStatus::Trading {
            100
        } else {
            0
        };
        let tick = Decimal::new(1, 2);
        DailyBar {
            security_id: id,
            trade_date,
            pre_close,
            open: close,
            high: close,
            low: close,
            close,
            volume,
            amount: close * Decimal::from(volume),
            trade_status,
            risk_status: RiskStatus::Normal,
            has_price_limit: true,
            limit_up: round_to_tick_half_up(pre_close * Decimal::new(110, 2), tick).unwrap(),
            limit_down: round_to_tick_half_up(pre_close * Decimal::new(90, 2), tick).unwrap(),
        }
    };
    let trading = TradeStatus::Trading;
    let mut bars = BTreeMap::from([(
        2014,
        vec![
            bar(prior, 716, 735, trading),
            bar(suspended, 735, 735, TradeStatus::Suspended),
            bar(reset, 795, 810, trading),
            bar(next, 760, 760, trading),
        ],
    )]);
    let action = CorporateAction {
        security_id: id,
        ex_date: next,
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: Decimal::new(50, 2),
        share_multiplier: Decimal::ONE,
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::new(10657894737, 10),
    };
    let actions = std::slice::from_ref(&action);
    let previous = store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_snapshot(
            &previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: None,
                industry: Some(&industry),
                actions,
                bars_by_year: &bars,
            },
            true,
        )
        .unwrap();
    store.verify_all().unwrap();
    assert_eq!(store.read_corporate_action().unwrap(), actions);

    let restructuring = CorporateAction {
        ex_date: reset,
        action_kind: ActionKind::Restructuring,
        cash_dividend_per_unit: Decimal::ZERO,
        cum_adj_factor: Decimal::new(9245283019, 10),
        ..action.clone()
    };
    store
        .publish_market_tables(&[restructuring, action.clone()], &bars, true)
        .unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 1, "{issues:?}");
    assert_eq!(issues[0].rule, ExchangeReferencePriceReset::RULE);
    assert!(issues[0].detail.contains("requires no corporate action"));

    bars.get_mut(&2014).unwrap()[2] = bar(reset, 794, 810, trading);
    let mut manifest = store.publish_market_tables(actions, &bars, true).unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 1, "{issues:?}");
    assert_eq!(issues[0].rule, ExchangeReferencePriceReset::RULE);
    assert!(issues[0].detail.contains("pre_close 7.94"));

    let entry = manifest.tables.corporate_action.as_mut().unwrap();
    let path = dir.path().join(&entry.path);
    fs::write(&path, b"unreadable").unwrap();
    (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let issues = store.verify_all_report().unwrap().issues;
    assert_eq!(issues.len(), 1, "{issues:?}");
    assert_eq!(issues[0].table, "corporate_action");
    assert_eq!(issues[0].rule, "parquet");
}

#[test]
fn snapshot_derives_from_retained_weights_and_verifies_actual_coverage() {
    use qsuite_core::{Decimal, IndexWeight, SecurityInfo};
    use qsuite_store::{SnapshotTables, hash_and_size_file, write_index_info_parquet};
    let dir = tempfile::tempdir().unwrap();
    let store = fixture::snapshot(dir.path(), "healthy");
    let calendar = store.read_trading_calendar().unwrap();
    let mut securities = store.read_security_info().unwrap();
    let index_id = "399006.SZ".parse().unwrap();
    let start = "1996-11-29".parse().unwrap();
    let mut dates = calendar.dates().to_vec();
    dates.insert(1, start);
    let calendar = qsuite_core::TradingCalendar::new(dates).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    let prior = store
        .publish_index_weight(&[IndexWeight {
            index_id,
            security_id: "600000.SH".parse().unwrap(),
            trade_date: start,
            weight: Decimal::ONE,
        }])
        .unwrap();
    assert_eq!(store.read_index_info().unwrap().len(), 1);
    securities.push(SecurityInfo::index(index_id, "index", start, None).unwrap());
    securities.sort_by_key(|s| s.security_id);
    let mut manifest = store
        .publish_snapshot(
            &prior,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: None,
                industry: Some(&store.read_security_industry().unwrap()),
                actions: &store.read_corporate_action().unwrap(),
                bars_by_year: &[(1996, store.read_daily_bar_year(1996).unwrap())].into(),
            },
            true,
        )
        .unwrap();
    store.verify_all().unwrap();
    assert_eq!(
        manifest.tables.index_daily_bar,
        prior.tables.index_daily_bar
    );
    assert_eq!(store.read_index_constituent().unwrap().len(), 2);
    let mut info = store.read_index_info().unwrap();
    let row = info.iter_mut().find(|r| r.index_id == index_id).unwrap();
    assert_eq!(row.daily_source, "tushare");
    assert_eq!(row.constituent_source, "monthly_weight");
    assert_eq!((row.daily_start, row.daily_end), (None, None));
    assert_eq!(row.constituent_start, Some(calendar.dates()[2]));
    row.constituent_start = Some(start);
    let entry = manifest.tables.index_info.as_mut().unwrap();
    let path = dir.path().join(&entry.path);
    write_index_info_parquet(&path, &info).unwrap();
    (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
    std::fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let report = store.verify_all_report().unwrap();
    assert_eq!(report.issues.len(), 1);
    assert_eq!(report.issues[0].table, "index_info");
    manifest.tables.index_info = None;
    std::fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    store.verify_all().unwrap();
}
