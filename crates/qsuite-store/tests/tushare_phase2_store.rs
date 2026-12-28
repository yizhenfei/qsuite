use std::{collections::BTreeMap, fs, fs::File, path::Path, sync::Arc, time::Duration};

use arrow_array::{
    ArrayRef, Date32Array, Decimal64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, Encoding},
    file::properties::WriterProperties,
};
use qsuite_core::*;
use qsuite_store::*;
use serde_json::{Value, json};

const TABLES: &[&str] = &[
    "forecast",
    "express",
    "index_weight",
    "share_float",
    "holder_trade",
    "repurchase",
    "holder_number",
    "pledge_stat",
    "fund_share",
];

fn date(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn stock() -> SecurityId {
    "600000.SH".parse().unwrap()
}

fn etf() -> SecurityId {
    "510300.SH".parse().unwrap()
}

fn first_date() -> TradeDate {
    date("2010-01-04")
}

fn latest_date() -> TradeDate {
    date("2015-01-05")
}

fn snapshot(root: &Path) -> DataStore {
    let store = DataStore::new(root);
    let trading_dates = [
        first_date(),
        date("2010-01-05"),
        date("2010-01-06"),
        latest_date(),
    ];
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(trading_dates)
            .collect(),
    )
    .unwrap();
    let securities = [
        SecurityInfo::etf(etf(), "基金", first_date(), None, SettlementCycle::TPlus1).unwrap(),
        SecurityInfo::stock(stock(), Board::Main, "股票", first_date(), None).unwrap(),
    ];
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    for security in &securities {
        for trade_date in trading_dates {
            bars.entry(trade_date.year()).or_default().push(DailyBar {
                security_id: security.security_id,
                trade_date,
                pre_close: Decimal::ONE,
                open: Decimal::ONE,
                high: Decimal::ONE,
                low: Decimal::ONE,
                close: Decimal::ONE,
                volume: 100,
                amount: 100.into(),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    let previous = store.publish_trading_calendar(&calendar).unwrap();
    let industry = SecurityIndustry {
        security_id: stock(),
        sector: "银行".into(),
        industry: "银行业".into(),
        subindustry: "银行业".into(),
        in_date: first_date(),
        out_date: None,
    };
    store
        .publish_snapshot(
            &previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: None,
                industry: Some(&[industry]),
                actions: &[],
                bars_by_year: &bars,
            },
            true,
        )
        .unwrap();
    store
}

#[derive(Default)]
struct Rows {
    forecast: Vec<Forecast>,
    express: Vec<Express>,
    index_weight: Vec<IndexWeight>,
    share_float: Vec<ShareFloat>,
    holder_trade: Vec<HolderTrade>,
    repurchase: Vec<Repurchase>,
    holder_number: Vec<HolderNumber>,
    pledge_stat: BTreeMap<i32, Vec<PledgeStat>>,
    fund_share: BTreeMap<i32, Vec<FundShare>>,
}

fn rows() -> Rows {
    let ann_date = date("2015-01-03");
    let end_date = date("2014-12-31");
    let money = Some(Decimal::new(123_456_789, PRICE_SCALE));
    let loss = money.map(|value| -value);
    let ratio = Decimal::new(123_457, RATIO_SCALE);
    let forecast = Forecast {
        security_id: stock(),
        end_date: date("2015-03-31"),
        ann_date,
        first_ann_date: Some(ann_date),
        forecast_type: "首亏".into(),
        p_change_min: Some(-ratio),
        p_change_max: Some(ratio),
        net_profit_min: loss,
        net_profit_max: money,
        last_parent_net: loss,
        update_flag: 0,
    };
    let revision = Forecast {
        ann_date: latest_date(),
        first_ann_date: None,
        forecast_type: "预增".into(),
        p_change_min: None,
        p_change_max: None,
        net_profit_min: None,
        net_profit_max: None,
        last_parent_net: None,
        update_flag: 1,
        ..forecast.clone()
    };
    let express = Express {
        security_id: stock(),
        end_date,
        ann_date,
        revenue: money,
        operate_profit: loss,
        total_profit: loss,
        n_income: loss,
        total_assets: money,
        equity_attr_p: money,
        diluted_eps: loss,
        bps: money,
        diluted_roe: Some(-ratio),
        update_flag: 1,
    };
    let float = ShareFloat {
        security_id: stock(),
        float_date: date("2015-02-01"),
        ann_date,
        float_share: i64::MAX,
        float_ratio: Some(ratio),
    };
    let trade = HolderTrade {
        security_id: stock(),
        ann_date,
        in_de: "DE".into(),
        holder_type: "G".into(),
        change_vol: 4_000_000_000,
        change_ratio: Some(ratio),
        avg_price: money,
    };
    let repurchase = Repurchase {
        security_id: stock(),
        ann_date,
        end_date: None,
        proc: "完成".into(),
        vol: Some(i64::MAX),
        amount: money,
        high_limit: money,
        low_limit: money,
    };
    let pledge = PledgeStat {
        security_id: stock(),
        end_date: date("2014-12-26"),
        pledge_count: 31,
        unrest_pledge: 9_000_000_000,
        rest_pledge: 6_000_000_000,
        total_share: i64::MAX,
        pledge_ratio: ratio,
    };
    let fund = |trade_date| FundShare {
        security_id: etf(),
        trade_date,
        fund_share: i64::MAX,
    };
    Rows {
        forecast: vec![forecast, revision],
        express: vec![express],
        index_weight: vec![IndexWeight {
            index_id: "399006.SZ".parse().unwrap(),
            trade_date: latest_date(),
            security_id: stock(),
            weight: Decimal::ONE,
        }],
        share_float: vec![float],
        holder_trade: vec![
            trade.clone(),
            HolderTrade {
                in_de: "IN".into(),
                change_ratio: None,
                avg_price: None,
                ..trade
            },
        ],
        repurchase: vec![
            repurchase.clone(),
            Repurchase {
                end_date: Some(date("2015-02-01")),
                proc: "预案".into(),
                vol: None,
                amount: None,
                high_limit: None,
                low_limit: None,
                ..repurchase
            },
        ],
        holder_number: vec![HolderNumber {
            security_id: stock(),
            end_date,
            ann_date,
            holder_num: 4_000_000_000,
        }],
        pledge_stat: BTreeMap::from([
            (2014, vec![pledge.clone()]),
            (
                2015,
                vec![PledgeStat {
                    end_date: date("2015-01-02"),
                    ..pledge
                }],
            ),
        ]),
        fund_share: BTreeMap::from([
            (
                2010,
                vec![
                    fund(first_date()),
                    fund(date("2010-01-05")),
                    fund(date("2010-01-06")),
                ],
            ),
            (2015, vec![fund(latest_date())]),
        ]),
    }
}

fn publish_all(store: &DataStore, rows: &Rows) -> Manifest {
    let before = store.read_manifest().unwrap();
    let mut candidate = before.clone();
    let cal = store.read_trading_calendar().unwrap();
    let securities = store.read_security_info().unwrap();
    let mut session = store.begin_publish().unwrap();
    macro_rules! stage {
        ($method:ident, $field:ident) => {
            DataStore::$method(
                &mut session,
                &mut candidate,
                &cal,
                &securities,
                &rows.$field,
            )
            .unwrap();
        };
    }
    stage!(stage_forecast, forecast);
    stage!(stage_express, express);
    stage!(stage_index_weight, index_weight);
    stage!(stage_share_float, share_float);
    stage!(stage_holder_trade, holder_trade);
    stage!(stage_repurchase, repurchase);
    stage!(stage_holder_number, holder_number);
    stage!(stage_pledge_stat, pledge_stat);
    stage!(stage_fund_share, fund_share);
    assert_eq!(store.read_manifest().unwrap(), before);
    session.commit(candidate).unwrap()
}

#[test]
fn all_tables_roundtrip_and_verify() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let input = rows();
    let manifest = publish_all(&store, &input);
    assert_eq!(store.read_forecast().unwrap(), input.forecast);
    assert_eq!(store.read_express().unwrap(), input.express);
    assert_eq!(store.read_index_weight().unwrap(), input.index_weight);
    assert_eq!(store.read_share_float().unwrap(), input.share_float);
    assert_eq!(store.read_holder_trade().unwrap(), input.holder_trade);
    assert_eq!(store.read_repurchase().unwrap(), input.repurchase);
    assert_eq!(store.read_holder_number().unwrap(), input.holder_number);
    assert_eq!(
        store.read_pledge_stat_year(2014).unwrap(),
        input.pledge_stat[&2014]
    );
    assert_eq!(
        store.read_fund_share_year(2010).unwrap(),
        input.fund_share[&2010]
    );
    assert_eq!(
        store.read_pledge_stat_range(2014, 2015).unwrap(),
        input
            .pledge_stat
            .into_values()
            .flatten()
            .collect::<Vec<_>>()
    );
    assert_eq!(
        store.read_fund_share_range(2010, 2015).unwrap(),
        input.fund_share.into_values().flatten().collect::<Vec<_>>()
    );
    assert_eq!(store.verify_forecast().unwrap(), input.forecast);
    let report = store.verify_all().unwrap();
    let manifest_json = serde_json::to_value(&manifest).unwrap();
    for &table in TABLES {
        let summary = report
            .tables
            .iter()
            .find(|summary| summary.name == table)
            .unwrap();
        assert_eq!(
            summary.row_count,
            manifest_json["tables"][table]["row_count"]
                .as_u64()
                .unwrap()
        );
        let entry = match table {
            "pledge_stat" | "fund_share" => &manifest_json["tables"][table]["partitions"][0],
            _ => &manifest_json["tables"][table],
        };
        let parquet = ParquetRecordBatchReaderBuilder::try_new(
            File::open(store.root().join(entry["path"].as_str().unwrap())).unwrap(),
        )
        .unwrap();
        for group in parquet.metadata().row_groups() {
            for column in group.columns() {
                assert!(matches!(column.compression(), Compression::ZSTD(_)));
                if matches!(
                    column.column_path().string().as_str(),
                    "forecast_type" | "in_de" | "holder_type" | "proc" | "index_id"
                ) {
                    assert!(
                        column
                            .encodings()
                            .any(|encoding| encoding == Encoding::RLE_DICTIONARY)
                    );
                }
            }
        }
    }
    for (table, year, dir) in [
        (manifest.tables.pledge_stat.unwrap(), 2014, PLEDGE_STAT_DIR),
        (manifest.tables.fund_share.unwrap(), 2010, FUND_SHARE_DIR),
    ] {
        assert_eq!(table.partitions.len(), 2);
        let part = &table.partitions[0];
        assert_eq!(part.year, year);
        assert_eq!(
            part.path,
            immutable_rel_path(dir, &year.to_string(), &part.sha256)
        );
    }
}

#[test]
fn phase1_manifests_roundtrip_without_phase2_fields() {
    let phase1 = json!({
        "schema_version": CURRENT_SCHEMA_VERSION,
        "generated_at": "2015-01-05T00:00:00Z",
        "calendar_start_date": CALENDAR_START_DATE.to_string(),
        "latest_trade_date": latest_date().to_string(),
        "tables": {
            "financial_report": {
                "path": "data/financial_report.0123456789abcdef.parquet",
                "row_count": 2, "byte_size": 80, "sha256": "0123456789abcdef"
            }
        }
    });
    let parsed: Manifest = serde_json::from_value(phase1.clone()).unwrap();
    parsed.validate_header().unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), phase1);
}

#[test]
fn gc_retains_current_and_archived_phase2_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let original = rows();
    let before = publish_all(&store, &original);
    let mut changed = rows();
    changed.forecast[0].forecast_type = "预减".into();
    changed.express[0].revenue = None;
    changed.index_weight[0].weight = Decimal::ZERO;
    changed.share_float[0].float_share = 0;
    changed.holder_trade[0].change_vol = 0;
    changed.repurchase[0].amount = None;
    changed.holder_number[0].holder_num = 1;
    changed.pledge_stat.get_mut(&2015).unwrap()[0].pledge_count = 0;
    changed.fund_share.get_mut(&2015).unwrap()[0].fund_share = 0;
    let current = publish_all(&store, &changed);
    let current_paths = current.referenced_paths();
    let historical: Vec<_> = before
        .referenced_paths()
        .into_iter()
        .filter(|path| !current_paths.contains(path))
        .collect();
    assert_eq!(historical.len(), TABLES.len());
    let orphan_dirs = [DATA_DIR, PLEDGE_STAT_DIR, FUND_SHARE_DIR];
    for partition_dir in orphan_dirs {
        fs::write(store.root().join(partition_dir).join("orphan.parquet"), []).unwrap();
    }
    assert_eq!(
        gc_unreferenced_parquet(store.root(), usize::MAX, Duration::ZERO)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert_eq!(
        gc_unreferenced_parquet(store.root(), 1, Duration::ZERO)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert!(
        historical
            .iter()
            .all(|path| store.root().join(path).is_file())
    );
    assert_eq!(
        gc_unreferenced_parquet(store.root(), 0, Duration::ZERO)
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
    assert_eq!(store.verify_manifest_files().unwrap(), current);
}

fn assert_issue(store: &DataStore, table: &str, detail: &str, options: VerifyOptions) {
    let report = store.verify_all_report_with_options(options).unwrap();
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.table == table && issue.detail.contains(detail)),
        "{table} did not report {detail:?}: {report:?}"
    );
}

fn relaxed() -> VerifyOptions {
    VerifyOptions {
        allow_coverage_lag: true,
    }
}

#[test]
fn fund_share_requires_full_daily_coverage_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let mut input = rows();
    input.fund_share.get_mut(&2010).unwrap().remove(1);
    store.publish_fund_share(&input.fund_share).unwrap();
    assert_issue(
        &store,
        "fund_share",
        "missing 1 trading date(s)",
        VerifyOptions::default(),
    );
    store.verify_all_with_options(relaxed()).unwrap();
    input.fund_share.remove(&2015);
    store.publish_fund_share(&input.fund_share).unwrap();
    assert_issue(
        &store,
        "fund_share",
        "lags calendar by 1 trading days",
        VerifyOptions::default(),
    );
    store.verify_all_with_options(relaxed()).unwrap();
    store.publish_fund_share(&BTreeMap::new()).unwrap();
    assert_issue(
        &store,
        "fund_share",
        "no rows for 4 expected trading dates starting at 2010-01-04",
        VerifyOptions::default(),
    );
    store.verify_all_with_options(relaxed()).unwrap();
}

fn manifest_entry_mut<'a>(manifest: &'a mut Value, table: &str) -> &'a mut Value {
    let entry = &mut manifest["tables"][table];
    match table {
        "pledge_stat" | "fund_share" => &mut entry["partitions"][0],
        _ => entry,
    }
}

fn write_manifest(store: &DataStore, manifest: &Value) {
    fs::write(store.manifest_path(), serde_json::to_vec(manifest).unwrap()).unwrap();
}

fn rewrite_column(path: &Path, column: &str, values: ArrayRef) {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    drop(reader);
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    columns[schema.index_of(column).unwrap()] = values;
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn verifier_checks_phase2_hashes_row_counts_and_partition_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let manifest = publish_all(&store, &rows());
    let original = serde_json::to_value(manifest).unwrap();

    for &table in TABLES {
        let mut invalid = original.clone();
        manifest_entry_mut(&mut invalid, table)["sha256"] = "bad digest".into();
        write_manifest(&store, &invalid);
        assert!(
            matches!(
                store.verify_all_report(),
                Err(StoreError::IntegrityMismatch { .. })
            ),
            "{table} hash"
        );

        let mut wrong_count = original.clone();
        let entry = manifest_entry_mut(&mut wrong_count, table);
        entry["row_count"] = (entry["row_count"].as_u64().unwrap() + 1).into();
        if matches!(table, "pledge_stat" | "fund_share") {
            let count = &mut wrong_count["tables"][table]["row_count"];
            *count = (count.as_u64().unwrap() + 1).into();
        }
        write_manifest(&store, &wrong_count);
        let report = store.verify_all_report().unwrap();
        assert!(
            report.issues.iter().any(|issue| {
                issue.table == table
                    && (issue.rule == "row_count" || issue.detail.contains("row_count"))
            }),
            "{report:?}"
        );
    }
    for table in ["pledge_stat", "fund_share"] {
        let mut wrong_year = original.clone();
        manifest_entry_mut(&mut wrong_year, table)["year"] = 2009.into();
        write_manifest(&store, &wrong_year);
        assert_issue(&store, table, "outside partition year", relaxed());

        let mut wrong_latest = original.clone();
        wrong_latest["tables"][table]["latest_trade_date"] = "2015-01-06".into();
        write_manifest(&store, &wrong_latest);
        assert_issue(&store, table, "differs from manifest", relaxed());
    }
}

fn dates(values: &[&str]) -> ArrayRef {
    Arc::new(Date32Array::from_iter_values(
        values.iter().map(|value| date(value).days_since_epoch()),
    ))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values.iter().copied()))
}

fn decimals(values: Vec<Option<i64>>, scale: u32) -> ArrayRef {
    Arc::new(
        Decimal64Array::from(values)
            .with_precision_and_scale(18, scale as i8)
            .unwrap(),
    )
}

#[test]
fn verifier_checks_rows_even_when_file_hashes_match() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let manifest = publish_all(&store, &rows());
    let original = serde_json::to_value(manifest).unwrap();
    let cases: [(&str, &str, ArrayRef, &str); 25] = [
        (
            "forecast",
            "ann_date",
            dates(&["2015-01-03", "2015-01-03"]),
            "duplicate",
        ),
        (
            "forecast",
            "ann_date",
            dates(&["2015-01-03", "2015-01-06"]),
            "exceeds latest_trade_date",
        ),
        (
            "forecast",
            "update_flag",
            Arc::new(Int32Array::from(vec![2, 1])),
            "update_flag",
        ),
        (
            "express",
            "ann_date",
            dates(&["2015-01-06"]),
            "exceeds latest_trade_date",
        ),
        (
            "express",
            "security_id",
            strings(&["999999.SH"]),
            "missing or ineligible security",
        ),
        (
            "index_weight",
            "index_id",
            strings(&["000001.SH"]),
            "unsupported index_id",
        ),
        (
            "index_weight",
            "weight",
            decimals(vec![Some(-1)], RATIO_SCALE),
            "between 0 and 1",
        ),
        (
            "index_weight",
            "weight",
            decimals(vec![Some(1_000_001)], RATIO_SCALE),
            "between 0 and 1",
        ),
        (
            "index_weight",
            "trade_date",
            dates(&["2015-01-03"]),
            "outside the trading calendar",
        ),
        (
            "index_weight",
            "security_id",
            strings(&["510300.SH"]),
            "missing or ineligible security",
        ),
        (
            "share_float",
            "float_share",
            Arc::new(Int64Array::from(vec![-1])),
            "float_share must be non-negative",
        ),
        (
            "share_float",
            "float_ratio",
            decimals(vec![Some(-1)], RATIO_SCALE),
            "float_ratio must be non-negative",
        ),
        ("holder_trade", "in_de", strings(&["DE", "DE"]), "duplicate"),
        (
            "holder_trade",
            "in_de",
            strings(&["DE", "XX"]),
            "in_de must be IN or DE",
        ),
        (
            "holder_trade",
            "holder_type",
            strings(&["G", "X"]),
            "holder_type must be G, P or C",
        ),
        (
            "holder_trade",
            "avg_price",
            decimals(vec![Some(-1), None], PRICE_SCALE),
            "avg_price must be non-negative",
        ),
        (
            "repurchase",
            "proc",
            strings(&["预案", "完成"]),
            "unordered",
        ),
        (
            "repurchase",
            "amount",
            decimals(vec![Some(-1), None], PRICE_SCALE),
            "amount must be non-negative",
        ),
        (
            "holder_number",
            "holder_num",
            Arc::new(Int64Array::from(vec![0])),
            "holder_num must be positive",
        ),
        (
            "pledge_stat",
            "pledge_count",
            Arc::new(Int32Array::from(vec![-1])),
            "pledge_count must be non-negative",
        ),
        (
            "pledge_stat",
            "security_id",
            strings(&["510300.SH"]),
            "missing or ineligible security",
        ),
        (
            "fund_share",
            "fund_share",
            Arc::new(Int64Array::from(vec![1, -1, 1])),
            "fund_share must be non-negative",
        ),
        (
            "fund_share",
            "security_id",
            strings(&["600000.SH", "600000.SH", "600000.SH"]),
            "missing or ineligible security",
        ),
        (
            "fund_share",
            "trade_date",
            dates(&["2010-01-04", "2010-01-05", "2010-01-07"]),
            "outside the trading calendar",
        ),
        (
            "fund_share",
            "trade_date",
            dates(&["2010-01-04", "2010-01-05", "2010-01-05"]),
            "duplicate",
        ),
    ];
    for (table, column, values, reason) in cases {
        let mut dirty = original.clone();
        let entry = manifest_entry_mut(&mut dirty, table);
        let path = store.root().join(entry["path"].as_str().unwrap());
        let clean_bytes = fs::read(&path).unwrap();
        rewrite_column(&path, column, values);
        let (bytes, sha) = hash_and_size_file(&path).unwrap();
        entry["byte_size"] = bytes.into();
        entry["sha256"] = sha.into();
        write_manifest(&store, &dirty);
        assert_issue(&store, table, reason, relaxed());
        fs::write(path, clean_bytes).unwrap();
    }

    let mut dirty = original;
    let entry = &mut dirty["tables"]["pledge_stat"]["partitions"][1];
    let path = store.root().join(entry["path"].as_str().unwrap());
    rewrite_column(&path, "end_date", dates(&["2015-01-09"]));
    let (bytes, sha) = hash_and_size_file(&path).unwrap();
    entry["byte_size"] = bytes.into();
    entry["sha256"] = sha.into();
    dirty["tables"]["pledge_stat"]["latest_trade_date"] = "2015-01-09".into();
    write_manifest(&store, &dirty);
    assert_issue(
        &store,
        "pledge_stat",
        "end_date 2015-01-09 exceeds latest_trade_date",
        relaxed(),
    );
}

#[test]
fn invalid_publication_preserves_the_active_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let store = snapshot(dir.path());
    let mut rows = rows();
    let current = publish_all(&store, &rows);

    rows.forecast[0].p_change_max = Some(Decimal::new(1, RATIO_SCALE + 1));
    let error = store.publish_forecast(&rows.forecast).unwrap_err();
    assert!(error.to_string().contains("exceeds scale"));

    let bad = BTreeMap::from([(2013, rows.pledge_stat[&2014].clone())]);
    let error = store.publish_pledge_stat(&bad).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("end_date outside partition year")
    );

    let mut securities = store.read_security_info().unwrap();
    securities.remove(0);
    let error = store.publish_security_info(&securities).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("missing or ineligible security 510300.SH")
    );

    let calendar =
        TradingCalendar::new(vec![CALENDAR_START_DATE, first_date(), latest_date()]).unwrap();
    let error = store.publish_trading_calendar(&calendar).unwrap_err();
    assert!(error.to_string().contains("outside the trading calendar"));
    assert_eq!(store.read_manifest().unwrap(), current);
}

#[test]
fn date_projection_uses_column_names_across_batches_and_checks_integrity() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let path = dir.path().join("sample.parquet");
    let count = 8193;
    let end = date("2023-12-31");
    let ann = date("2024-02-01");
    let older = date("2023-01-01");
    let mut ends = vec![older.days_since_epoch(); count];
    let mut anns = ends.clone();
    ends[0] = end.days_since_epoch();
    anns[count - 1] = ann.days_since_epoch();
    let batch = RecordBatch::try_from_iter([
        ("end_date", Arc::new(Date32Array::from(ends)) as ArrayRef),
        (
            "unused",
            Arc::new(Int64Array::from(vec![1; count])) as ArrayRef,
        ),
        ("ann_date", Arc::new(Date32Array::from(anns)) as ArrayRef),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let (byte_size, sha256) = hash_and_size_file(&path).unwrap();
    let mut entry = TableEntry {
        path: "sample.parquet".into(),
        row_count: count as u64,
        byte_size,
        sha256,
    };
    assert_eq!(
        store
            .latest_dates(&entry, ["ann_date", "end_date"])
            .unwrap(),
        [Some(ann), Some(end)]
    );
    assert!(store.latest_dates(&entry, ["missing"]).is_err());
    assert!(store.latest_dates(&entry, ["unused"]).is_err());
    entry.row_count += 1;
    assert!(store.latest_dates(&entry, ["end_date"]).is_err());
    entry.row_count -= 1;
    entry.sha256.clear();
    assert!(matches!(
        store.latest_dates(&entry, ["end_date"]),
        Err(StoreError::IntegrityMismatch { .. })
    ));
}
