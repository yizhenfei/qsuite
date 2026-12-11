use arrow_array::{Decimal64Array, RecordBatch};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use qsuite_core::*;
use qsuite_store::*;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::Path,
    sync::Arc,
};

pub const CASES: &[(&str, &str)] = &[
    ("healthy", ""),
    ("missing", "missing_bar"),
    ("extra", "unexpected_bar"),
    ("limit", "invalid daily bar"),
    ("amount", "vwap_range"),
    ("regime", "price_limit_rule"),
    ("orphan", "999999.SH"),
    ("gap", "unregistered_gap"),
    ("hash", "integrity mismatch"),
    ("industry", "510300.SH"),
    ("factor", "cum_adj_factor"),
    ("reference", "reference_price"),
    ("first_action", "previous_bar"),
    ("unpaired", "missing_table"),
];

pub fn snapshot(root: &Path, case: &str) -> DataStore {
    let store = DataStore::new(root);
    let start: TradeDate = "1996-12-16".parse().unwrap();
    let ex = start.next_day().unwrap();
    let end = ex.next_day().unwrap();
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, start, ex, end]).unwrap();
    let stock = "600000.SH".parse().unwrap();
    let etf = "510300.SH".parse().unwrap();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![
        SecurityInfo::index(index, "指数", start, None).unwrap(),
        SecurityInfo::etf(
            etf,
            "基金",
            end.next_day().unwrap(),
            None,
            SettlementCycle::TPlus1,
        )
        .unwrap(),
        SecurityInfo::stock(stock, Board::Main, "股票", start, Some(end)).unwrap(),
    ];
    let tick = securities[2].tick_size.unwrap();
    let bar = |trade_date, price: i64| DailyBar {
        security_id: stock,
        trade_date,
        pre_close: price.into(),
        open: price.into(),
        high: price.into(),
        low: price.into(),
        close: price.into(),
        volume: 100,
        amount: (price * 100).into(),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: true,
        limit_up: round_to_tick_half_up(Decimal::from(price) * Decimal::new(110, 2), tick).unwrap(),
        limit_down: round_to_tick_half_up(Decimal::from(price) * Decimal::new(90, 2), tick)
            .unwrap(),
    };
    let mut rows = vec![bar(start, 10), bar(ex, 9)];
    let action = CorporateAction {
        security_id: stock,
        ex_date: ex,
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: 1.into(),
        share_multiplier: 1.into(),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::new(11111111111, 10),
    };
    let industry = SecurityIndustry {
        security_id: stock,
        sector: "银行".into(),
        industry: "银行业".into(),
        subindustry: "银行业".into(),
        in_date: start,
        out_date: None,
    };
    let member = IndexConstituent::new(index, stock, start, None).unwrap();
    let mut members = vec![member];
    if case == "counts" {
        members.clear();
        for n in 1..=300 {
            let id = format!("{}.SH", 600000 + n).parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "股票", start, None).unwrap());
            members
                .push(IndexConstituent::new(index, id, start, (n == 300).then_some(ex)).unwrap());
            for date in [start, ex, end] {
                rows.push(DailyBar {
                    security_id: id,
                    ..bar(date, 10)
                });
            }
        }
    }
    let index_bar = IndexDailyBar::new(
        index,
        start,
        10.into(),
        10.into(),
        10.into(),
        10.into(),
        10.into(),
        10,
        100.into(),
    )
    .unwrap();
    let previous = store.publish_trading_calendar(&calendar).unwrap();
    let mut m = store
        .publish_snapshot(
            &previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: Some((&[index_bar], &members)),
                industry: Some(std::slice::from_ref(&industry)),
                actions: std::slice::from_ref(&action),
                bars_by_year: &BTreeMap::from([(1996, rows.clone())]),
            },
            true,
        )
        .unwrap();
    let daily = m.tables.daily_bar.as_mut().unwrap();
    let p = &mut daily.partitions[0];
    let path = root.join(&p.path);
    match case {
        "healthy" | "counts" => return store,
        "hash" => {
            let mut bytes = fs::read(&path).unwrap();
            bytes[0] ^= 1;
            fs::write(path, bytes).unwrap();
            return store;
        }
        "missing" | "extra" | "limit" | "amount" | "regime" => {
            match case {
                "missing" => {
                    rows.remove(1);
                }
                "extra" => rows.push(bar(end, 9)),
                "amount" => rows[1].amount *= Decimal::from(100),
                "regime" => rows[0].risk_status = RiskStatus::St,
                _ => {}
            }
            write_daily_bar_parquet(&path, 1996, &rows).unwrap();
            if case == "limit" {
                let mut reader =
                    ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
                        .unwrap()
                        .build()
                        .unwrap();
                let batch = reader.next().unwrap().unwrap();
                let schema = batch.schema();
                let mut cols = batch.columns().to_vec();
                cols[schema.index_of("high").unwrap()] = Arc::new(
                    Decimal64Array::from(vec![120000, 90000])
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                );
                let dirty = RecordBatch::try_new(schema.clone(), cols).unwrap();
                let mut writer = ArrowWriter::try_new(
                    File::create(&path).unwrap(),
                    schema,
                    Some(
                        parquet::file::properties::WriterProperties::builder()
                            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
                            .build(),
                    ),
                )
                .unwrap();
                writer.write(&dirty).unwrap();
                writer.close().unwrap();
            }
            (p.byte_size, p.sha256) = hash_and_size_file(&path).unwrap();
            daily.row_count = rows.len() as u64;
            p.row_count = daily.row_count;
        }
        "industry" | "orphan" | "gap" | "factor" | "reference" | "first_action" => {
            let entry = match case {
                "industry" => m.tables.security_industry.as_mut().unwrap(),
                "orphan" => m.tables.index_constituent.as_mut().unwrap(),
                _ => m.tables.corporate_action.as_mut().unwrap(),
            };
            let path = root.join(&entry.path);
            match case {
                "industry" => write_security_industry_parquet(
                    &path,
                    &[SecurityIndustry {
                        security_id: etf,
                        ..industry
                    }],
                ),
                "orphan" => write_index_constituent_parquet(
                    &path,
                    &[IndexConstituent {
                        security_id: "999999.SH".parse().unwrap(),
                        ..member
                    }],
                ),
                "gap" => {
                    entry.row_count = 0;
                    write_corporate_action_parquet(&path, &[])
                }
                "factor" => write_corporate_action_parquet(
                    &path,
                    &[CorporateAction {
                        cum_adj_factor: 1.into(),
                        ..action
                    }],
                ),
                "reference" => write_corporate_action_parquet(
                    &path,
                    &[CorporateAction {
                        cash_dividend_per_unit: Decimal::new(1, 1),
                        ..action
                    }],
                ),
                _ => write_corporate_action_parquet(
                    &path,
                    &[CorporateAction {
                        ex_date: start,
                        ..action
                    }],
                ),
            }
            .unwrap();
            (entry.byte_size, entry.sha256) = hash_and_size_file(&path).unwrap();
        }
        "unpaired" => m.tables.index_constituent = None,
        _ => unreachable!(),
    }
    fs::write(store.manifest_path(), serde_json::to_vec(&m).unwrap()).unwrap();
    store
}
