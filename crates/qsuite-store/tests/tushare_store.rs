mod support {
    #[allow(dead_code)]
    pub mod full_snapshot;
}

use arrow_array::{ArrayRef, Date32Array, Decimal64Array, RecordBatch, StringArray};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use qsuite_core::*;
use qsuite_store::*;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::Path,
    sync::Arc,
    time::Duration,
};
use support::full_snapshot::snapshot;

const YEAR: i32 = 1996;

fn trade_date() -> TradeDate {
    "1996-12-16".parse().unwrap()
}

fn daily_basic() -> DailyBasic {
    DailyBasic {
        security_id: "600000.SH".parse().unwrap(),
        trade_date: trade_date(),
        turnover_rate: Some(Decimal::new(3, RATIO_SCALE)),
        turnover_rate_f: Some(Decimal::new(4, RATIO_SCALE)),
        pe: Some(Decimal::new(5, PRICE_SCALE)),
        pe_ttm: Some(Decimal::new(6, PRICE_SCALE)),
        pb: Some(Decimal::new(7, PRICE_SCALE)),
        ps: Some(Decimal::new(8, PRICE_SCALE)),
        ps_ttm: Some(Decimal::new(9, PRICE_SCALE)),
        dv_ratio: Some(Decimal::new(10, RATIO_SCALE)),
        dv_ttm: Some(Decimal::new(11, RATIO_SCALE)),
        free_share: Some(i64::MAX),
    }
}

fn margin() -> MarginTrading {
    MarginTrading {
        security_id: "510300.SH".parse().unwrap(),
        trade_date: trade_date(),
        margin_balance: Decimal::new(3, PRICE_SCALE),
        margin_buy: Decimal::new(4, PRICE_SCALE),
        margin_repay: Some(Decimal::new(5, PRICE_SCALE)),
        short_balance: Some(Decimal::new(6, PRICE_SCALE)),
        short_volume: 7 * 1_000_000_000,
        short_sell_volume: 8 * 1_000_000_000,
        short_repay_volume: Some(i64::MAX),
    }
}

fn money_flow() -> MoneyFlow {
    MoneyFlow {
        security_id: "600000.SH".parse().unwrap(),
        trade_date: trade_date(),
        buy_sm_vol: 3 * 1_000_000_000,
        sell_sm_vol: 4 * 1_000_000_000,
        buy_md_vol: 5 * 1_000_000_000,
        sell_md_vol: 6 * 1_000_000_000,
        buy_lg_vol: 7 * 1_000_000_000,
        sell_lg_vol: 8 * 1_000_000_000,
        buy_elg_vol: 9 * 1_000_000_000,
        sell_elg_vol: 10 * 1_000_000_000,
        buy_sm_amount: Decimal::new(11, PRICE_SCALE),
        sell_sm_amount: Decimal::new(12, PRICE_SCALE),
        buy_md_amount: Decimal::new(13, PRICE_SCALE),
        sell_md_amount: Decimal::new(14, PRICE_SCALE),
        buy_lg_amount: Decimal::new(15, PRICE_SCALE),
        sell_lg_amount: Decimal::new(16, PRICE_SCALE),
        buy_elg_amount: Decimal::new(17, PRICE_SCALE),
        sell_elg_amount: Decimal::new(18, PRICE_SCALE),
        net_mf_vol: -81,
        net_mf_amount: Decimal::new(-42, PRICE_SCALE),
    }
}

fn financial() -> FinancialReport {
    FinancialReport {
        security_id: "600000.SH".parse().unwrap(),
        end_date: "1996-09-30".parse().unwrap(),
        ann_date: "1996-12-15".parse().unwrap(),
        update_flag: 0,
        comp_type: 2,
        total_revenue: Some(Decimal::new(-6, PRICE_SCALE)),
        revenue: Some(Decimal::new(-7, PRICE_SCALE)),
        oper_cost: Some(Decimal::new(-8, PRICE_SCALE)),
        operate_profit: Some(Decimal::new(-9, PRICE_SCALE)),
        n_income: Some(Decimal::new(-10, PRICE_SCALE)),
        n_income_attr_p: Some(Decimal::new(-11, PRICE_SCALE)),
        profit_dedt: Some(Decimal::new(-12, PRICE_SCALE)),
        rd_exp: Some(Decimal::new(-13, PRICE_SCALE)),
        total_assets: Some(Decimal::new(-14, PRICE_SCALE)),
        total_liab: Some(Decimal::new(-15, PRICE_SCALE)),
        equity_attr_p: Some(Decimal::new(-16, PRICE_SCALE)),
        total_cur_assets: Some(Decimal::new(-17, PRICE_SCALE)),
        total_cur_liab: Some(Decimal::new(-18, PRICE_SCALE)),
        money_cap: Some(Decimal::new(-19, PRICE_SCALE)),
        inventories: Some(Decimal::new(-20, PRICE_SCALE)),
        accounts_receiv: Some(Decimal::new(-21, PRICE_SCALE)),
        n_cashflow_act: Some(Decimal::new(-22, PRICE_SCALE)),
        n_cashflow_inv_act: Some(Decimal::new(-23, PRICE_SCALE)),
        capex: Some(Decimal::new(-24, PRICE_SCALE)),
        roe: Some(Decimal::new(25, RATIO_SCALE)),
        roe_dt: Some(Decimal::new(26, RATIO_SCALE)),
        roa: Some(Decimal::new(27, RATIO_SCALE)),
        grossprofit_margin: Some(Decimal::new(28, RATIO_SCALE)),
    }
}

fn daily_basic_with_nulls() -> DailyBasic {
    DailyBasic {
        trade_date: trade_date().next_day().unwrap(),
        turnover_rate: None,
        turnover_rate_f: None,
        pe: None,
        pe_ttm: None,
        pb: None,
        ps: None,
        ps_ttm: None,
        dv_ratio: None,
        dv_ttm: None,
        free_share: None,
        ..daily_basic()
    }
}

fn margin_with_nulls() -> MarginTrading {
    MarginTrading {
        trade_date: trade_date().next_day().unwrap(),
        margin_repay: None,
        short_balance: None,
        short_repay_volume: None,
        ..margin()
    }
}

fn financial_with_nulls() -> FinancialReport {
    FinancialReport {
        ann_date: trade_date(),
        update_flag: 1,
        total_revenue: None,
        revenue: None,
        oper_cost: None,
        operate_profit: None,
        n_income: None,
        n_income_attr_p: None,
        profit_dedt: None,
        rd_exp: None,
        total_assets: None,
        total_liab: None,
        equity_attr_p: None,
        total_cur_assets: None,
        total_cur_liab: None,
        money_cap: None,
        inventories: None,
        accounts_receiv: None,
        n_cashflow_act: None,
        n_cashflow_inv_act: None,
        capex: None,
        roe: None,
        roe_dt: None,
        roa: None,
        grossprofit_margin: None,
        ..financial()
    }
}

fn publish_datasets(store: &DataStore) -> Manifest {
    store
        .publish_daily_basic(&BTreeMap::from([(
            YEAR,
            vec![daily_basic(), daily_basic_with_nulls()],
        )]))
        .unwrap();
    store
        .publish_margin_trading(&BTreeMap::from([(
            YEAR,
            vec![margin(), margin_with_nulls()],
        )]))
        .unwrap();
    store
        .publish_money_flow(&BTreeMap::from([(YEAR, vec![money_flow()])]))
        .unwrap();
    store
        .publish_financial_report(&[financial(), financial_with_nulls()])
        .unwrap()
}

#[test]
fn roundtrips_and_verifies_datasets() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path(), "healthy");
    let manifest = publish_datasets(&store);
    assert_eq!(
        store.read_daily_basic_year(YEAR).unwrap(),
        [daily_basic(), daily_basic_with_nulls()]
    );
    assert_eq!(
        store.read_margin_trading_year(YEAR).unwrap(),
        [margin(), margin_with_nulls()]
    );
    assert_eq!(store.read_money_flow_year(YEAR).unwrap(), [money_flow()]);
    assert_eq!(
        store.read_financial_report().unwrap(),
        [financial(), financial_with_nulls()]
    );
    assert_eq!(
        store.verify_financial_report().unwrap(),
        [financial(), financial_with_nulls()]
    );
    assert!(store.read_margin_trading_year(YEAR + 1).unwrap().is_empty());
    for (name, table, count, latest) in [
        (
            "daily_basic",
            manifest.tables.daily_basic.as_ref().unwrap(),
            2,
            "1996-12-17",
        ),
        (
            "margin_trading",
            manifest.tables.margin_trading.as_ref().unwrap(),
            2,
            "1996-12-17",
        ),
        (
            "money_flow",
            manifest.tables.money_flow.as_ref().unwrap(),
            1,
            "1996-12-16",
        ),
    ] {
        assert_eq!(table.row_count, count);
        assert_eq!(table.latest_trade_date.as_deref(), Some(latest));
        assert_eq!(
            table.partitions[0].path,
            immutable_rel_path(&format!("data/{name}"), "1996", &table.partitions[0].sha256)
        );
    }
    let report = store.verify_all().unwrap();
    for name in [
        "daily_basic",
        "margin_trading",
        "money_flow",
        "financial_report",
    ] {
        assert!(report.tables.iter().any(|summary| summary.name == name));
    }
}

#[test]
fn partitions_across_years_and_validates_before_publish() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = daily_basic();
    let second = DailyBasic {
        trade_date: "1997-01-02".parse().unwrap(),
        ..daily_basic()
    };
    let calendar = TradingCalendar::new(vec![
        CALENDAR_START_DATE,
        first.trade_date,
        second.trade_date,
    ])
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    let security = SecurityInfo::stock(
        first.security_id,
        Board::Main,
        "股票",
        first.trade_date,
        None,
    )
    .unwrap();
    store.publish_security_info(&[security]).unwrap();
    let rows = BTreeMap::from([
        (YEAR, vec![first.clone()]),
        (YEAR + 1, vec![second.clone()]),
    ]);
    let manifest = store.publish_daily_basic(&rows).unwrap();
    assert_eq!(
        store.read_daily_basic_range(YEAR, YEAR + 1).unwrap(),
        [first.clone(), second.clone()]
    );
    assert_eq!(
        manifest
            .tables
            .daily_basic
            .as_ref()
            .unwrap()
            .latest_trade_date
            .as_deref(),
        Some("1997-01-02")
    );

    let error = validate_daily_basic_table(&[daily_basic_with_nulls(), first.clone()]).unwrap_err();
    assert!(error.to_string().contains("unordered"));
    for (bad, reason) in [
        (
            BTreeMap::from([(YEAR, vec![second])]),
            "outside partition year",
        ),
        (
            BTreeMap::from([(YEAR, vec![first.clone(), first.clone()])]),
            "duplicate",
        ),
        (
            BTreeMap::from([(YEAR, vec![daily_basic_with_nulls()])]),
            "outside the trading calendar",
        ),
        (
            BTreeMap::from([(
                YEAR,
                vec![DailyBasic {
                    pe: Some(Decimal::new(1, 5)),
                    ..first.clone()
                }],
            )]),
            "exceeds scale",
        ),
    ] {
        let error = store.publish_daily_basic(&bad).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(store.read_manifest().unwrap(), manifest);
    }
    assert!(store.publish_security_info(&[]).is_err());
    let narrower = TradingCalendar::new(vec![CALENDAR_START_DATE, calendar.last()]).unwrap();
    let error = store.publish_trading_calendar(&narrower).unwrap_err();
    assert!(error.to_string().contains("outside the trading calendar"));
    assert_eq!(store.read_manifest().unwrap(), manifest);

    let empty = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    assert_eq!(empty.tables.daily_basic.unwrap().latest_trade_date, None);
    assert!(store.read_daily_basic_year(YEAR).unwrap().is_empty());
}

#[test]
fn gc_protects_current_and_retained_dataset_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path(), "healthy");
    let before = publish_datasets(&store);
    let calendar = store.read_trading_calendar().unwrap();
    let securities = store.read_security_info().unwrap();
    let mut after = before.clone();
    let mut session = store.begin_publish().unwrap();
    DataStore::stage_daily_basic(
        &mut session,
        &mut after,
        &calendar,
        &securities,
        &BTreeMap::from([(YEAR, vec![daily_basic()])]),
    )
    .unwrap();
    DataStore::stage_margin_trading(
        &mut session,
        &mut after,
        &calendar,
        &securities,
        &BTreeMap::from([(YEAR, vec![margin()])]),
    )
    .unwrap();
    let changed = MoneyFlow {
        net_mf_vol: 1,
        ..money_flow()
    };
    DataStore::stage_money_flow(
        &mut session,
        &mut after,
        &calendar,
        &securities,
        &BTreeMap::from([(YEAR, vec![changed])]),
    )
    .unwrap();
    DataStore::stage_financial_report(
        &mut session,
        &mut after,
        &calendar,
        &securities,
        &[financial()],
    )
    .unwrap();
    assert_eq!(store.read_manifest().unwrap(), before);
    let after = session.commit(after).unwrap();
    let historical: Vec<_> = before
        .referenced_paths()
        .into_iter()
        .filter(|path| !after.referenced_paths().contains(path))
        .collect();
    assert_eq!(historical.len(), 4);
    let orphan_dirs = [
        DAILY_BASIC_DIR,
        MARGIN_TRADING_DIR,
        MONEY_FLOW_DIR,
        DATA_DIR,
    ];
    for dataset in orphan_dirs {
        fs::write(store.root().join(dataset).join("orphan.parquet"), []).unwrap();
    }
    assert_eq!(
        gc_unreferenced_parquet(dir.path(), usize::MAX, Duration::ZERO)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert!(
        historical
            .iter()
            .all(|path| store.root().join(path).exists())
    );
    assert_eq!(
        gc_unreferenced_parquet(dir.path(), 1, Duration::ZERO)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert_eq!(
        gc_unreferenced_parquet(dir.path(), 0, Duration::ZERO)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert!(
        historical
            .iter()
            .all(|path| store.root().join(path).is_file())
    );
    assert!(
        orphan_dirs
            .iter()
            .all(|dir| store.root().join(dir).join("orphan.parquet").is_file())
    );
    assert_eq!(store.verify_manifest_files().unwrap(), after);
    store.verify_all().unwrap();
}

fn rewrite_column(path: &Path, name: &str, column: ArrayRef) {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    drop(reader);
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    columns[schema.index_of(name).unwrap()] = column;
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn set_manifest_json(store: &DataStore, value: &Value) {
    fs::write(store.manifest_path(), serde_json::to_vec(value).unwrap()).unwrap();
}

fn assert_issue(store: &DataStore, table: &str, detail: &str) {
    let report = store.verify_all_report().unwrap();
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.table == table && issue.detail.contains(detail)),
        "{report:?}"
    );
}

#[test]
fn verifier_rejects_invalid_records_with_matching_hashes() {
    let trade = trade_date().days_since_epoch();
    let dates = |values| Arc::new(Date32Array::from(values)) as ArrayRef;
    let ratio = |values| {
        Arc::new(
            Decimal64Array::from(values)
                .with_precision_and_scale(18, 6)
                .unwrap(),
        ) as ArrayRef
    };
    let amount = |values| {
        Arc::new(
            Decimal64Array::from(values)
                .with_precision_and_scale(18, 4)
                .unwrap(),
        ) as ArrayRef
    };
    let missing_id = Arc::new(StringArray::from(vec!["999999.SH", "999999.SH"]));
    let end = financial().end_date;
    let ann = financial().ann_date.days_since_epoch();
    for (table, column, values, detail) in [
        (
            "daily_basic",
            "trade_date",
            dates(vec![trade, trade]),
            "duplicate",
        ),
        (
            "daily_basic",
            "trade_date",
            dates(vec![trade - 2, trade]),
            "outside the trading calendar",
        ),
        (
            "daily_basic",
            "security_id",
            missing_id,
            "missing or ineligible security",
        ),
        (
            "daily_basic",
            "turnover_rate_f",
            ratio(vec![Some(-1), None]),
            "turnover_rate_f",
        ),
        (
            "daily_basic",
            "dv_ratio",
            ratio(vec![Some(-1), None]),
            "dv_ratio",
        ),
        (
            "margin_trading",
            "margin_repay",
            amount(vec![Some(-1), None]),
            "margin_repay",
        ),
        (
            "money_flow",
            "buy_elg_amount",
            amount(vec![Some(-1)]),
            "buy_elg_amount",
        ),
        (
            "financial_report",
            "ann_date",
            dates(vec![ann, ann]),
            "duplicate",
        ),
        (
            "financial_report",
            "ann_date",
            dates(vec![end.prev_day().unwrap().days_since_epoch(), trade]),
            "precedes end_date",
        ),
        (
            "financial_report",
            "ann_date",
            dates(vec![ann, trade + 3]),
            "exceeds latest_trade_date",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = snapshot(dir.path(), "healthy");
        let manifest = publish_datasets(&store);
        let mut json = serde_json::to_value(&manifest).unwrap();
        let mut entry = &mut json["tables"][table];
        if table != "financial_report" {
            entry = &mut entry["partitions"][0];
        }
        let path = store.root().join(entry["path"].as_str().unwrap());
        rewrite_column(&path, column, values);
        let (size, digest) = hash_and_size_file(&path).unwrap();
        entry["sha256"] = digest.into();
        entry["byte_size"] = size.into();
        set_manifest_json(&store, &json);
        assert_issue(&store, table, detail);
    }
}

#[test]
fn verifier_checks_partition_metadata_row_counts_and_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path(), "healthy");
    let manifest = publish_datasets(&store);
    let original = serde_json::to_value(&manifest).unwrap();
    let mut json = original.clone();
    json["tables"]["financial_report"]["row_count"] = 3.into();
    json["tables"]["margin_trading"]["latest_trade_date"] = "1996-12-18".into();
    json["tables"]["daily_basic"]["row_count"] = 3.into();
    json["tables"]["daily_basic"]["partitions"][0]["row_count"] = 3.into();
    json["tables"]["money_flow"]["partitions"][0]["year"] = (YEAR + 1).into();
    set_manifest_json(&store, &json);
    assert_issue(&store, "daily_basic", "row_count");
    assert_issue(&store, "margin_trading", "latest_trade_date");
    assert_issue(&store, "money_flow", "outside partition year");
    assert_issue(&store, "financial_report", "expected 3");

    for pointer in [
        "/tables/daily_basic/partitions/0",
        "/tables/margin_trading/partitions/0",
        "/tables/money_flow/partitions/0",
        "/tables/financial_report",
    ] {
        let mut json = original.clone();
        json.pointer_mut(pointer).unwrap()["sha256"] = "invalid".into();
        set_manifest_json(&store, &json);
        assert!(matches!(
            store.verify_all_report(),
            Err(StoreError::IntegrityMismatch { .. })
        ));
    }
}

#[test]
fn verifier_rejects_missing_trading_date_within_coverage_window() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let d0 = TradeDate::from_ymd(2015, 1, 5).unwrap();
    let d1 = TradeDate::from_ymd(2015, 1, 6).unwrap();
    let d2 = TradeDate::from_ymd(2015, 1, 7).unwrap();
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1, d2]).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_security_info(&[SecurityInfo {
            security_id: "600000.SH".parse().unwrap(),
            security_type: SecurityType::Stock,
            exchange: Exchange::Sse,
            board: Board::Main,
            display_name: "浦发银行".into(),
            list_date: CALENDAR_START_DATE,
            delist_date: None,
            tick_size: Some(Decimal::new(1, 2)),
            min_order_qty: Some(100),
            order_qty_step: Some(100),
            settlement_cycle: Some(SettlementCycle::TPlus1),
            fee_type: Some(FeeType::Stock),
        }])
        .unwrap();

    // Deliberately omit d1 (2015-01-06) from daily_basic while covering d0 and d2.
    let gap_rows = vec![
        DailyBasic {
            trade_date: d0,
            ..daily_basic()
        },
        DailyBasic {
            trade_date: d2,
            ..daily_basic()
        },
    ];
    store
        .publish_daily_basic(&BTreeMap::from([(2015, gap_rows)]))
        .unwrap();
    assert_issue(&store, "daily_basic", "missing 1 trading date(s)");
    let relaxed = store
        .verify_all_report_with_options(VerifyOptions {
            allow_coverage_lag: true,
        })
        .unwrap();
    assert!(
        !relaxed
            .issues
            .iter()
            .any(|issue| issue.table == "daily_basic"),
        "expected allow_coverage_lag=true to skip daily_basic coverage gap check: {:?}",
        relaxed.issues
    );
}
