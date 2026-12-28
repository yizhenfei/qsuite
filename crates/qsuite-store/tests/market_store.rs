use arrow_schema::DataType;
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Compression};
use qsuite_core::*;
use qsuite_store::*;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Temp(DataStore);
impl Temp {
    fn new() -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "market-store-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(DataStore::new(dir))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(self.0.root()).unwrap();
    }
}
fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn bar(date: TradeDate) -> DailyBar {
    DailyBar {
        security_id: "600000.SH".parse().unwrap(),
        trade_date: date,
        pre_close: 10.into(),
        open: 10.into(),
        high: 11.into(),
        low: 9.into(),
        close: 10.into(),
        volume: 123,
        amount: Decimal::new(12345, 4),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: true,
        limit_up: 11.into(),
        limit_down: 9.into(),
    }
}
fn action(date: TradeDate) -> CorporateAction {
    CorporateAction {
        security_id: bar(date).security_id,
        ex_date: date,
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: Decimal::new(12345678, 8),
        share_multiplier: Decimal::ONE,
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::new(12345678901, 10),
    }
}
fn schema(path: &Path, fields: &[(&str, DataType)]) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    assert_eq!(builder.schema().fields().len(), fields.len());
    for (field, (name, ty)) in builder.schema().fields().iter().zip(fields) {
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), ty);
        assert!(!field.is_nullable());
    }
    for group in builder.metadata().row_groups() {
        for col in group.columns() {
            assert!(matches!(col.compression(), Compression::ZSTD(_)));
        }
    }
}
#[test]
fn schema_batches_and_empty_events() {
    use DataType::*;
    let temp = Temp::new();
    let p = temp.0.root().join("test.parquet");
    let date = d("2024-01-01");
    let a = action(date);
    write_corporate_action_parquet(&p, &[]).unwrap();
    assert!(read_corporate_action_parquet(&p).unwrap().is_empty());
    write_corporate_action_parquet(&p, std::slice::from_ref(&a)).unwrap();
    assert_eq!(
        read_corporate_action_parquet(&p).unwrap(),
        std::slice::from_ref(&a)
    );
    schema(
        &p,
        &[
            ("security_id", Utf8),
            ("ex_date", Date32),
            ("action_kind", Utf8),
            ("cash_dividend_per_unit", Decimal64(18, 8)),
            ("share_multiplier", Decimal64(18, 8)),
            ("rights_ratio", Decimal64(18, 8)),
            ("rights_price", Decimal64(18, 4)),
            ("cum_adj_factor", Decimal64(18, 10)),
        ],
    );
    let five_kinds = [
        a.clone(),
        CorporateAction {
            security_id: "510300.SH".parse().unwrap(),
            ex_date: date,
            action_kind: ActionKind::EtfSplit,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: 2.into(),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: 2.into(),
        },
        CorporateAction {
            ex_date: date.next_day().unwrap(),
            action_kind: ActionKind::RightsIssue,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: Decimal::new(30_000_000, 8),
            rights_price: Decimal::new(50_000, 4),
            cum_adj_factor: Decimal::new(11_000_000_000, 10),
            ..a.clone()
        },
        CorporateAction {
            ex_date: d("2024-01-03"),
            action_kind: ActionKind::Restructuring,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::new(12_000_000_000, 10),
            ..a.clone()
        },
        CorporateAction {
            ex_date: d("2024-01-04"),
            action_kind: ActionKind::ShareReform,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::new(130_000_000, 8),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::new(13_000_000_000, 10),
            ..a.clone()
        },
    ];
    let mut sorted_kinds = five_kinds.to_vec();
    sorted_kinds.sort_by_key(|r| (r.security_id, r.ex_date));
    write_corporate_action_parquet(&p, &sorted_kinds).unwrap();
    assert_eq!(read_corporate_action_parquet(&p).unwrap(), sorted_kinds);
    assert!(
        validate_corporate_action_table(&[action(date.next_day().unwrap()), a.clone()]).is_err()
    );
    for bad in [
        CorporateAction {
            cash_dividend_per_unit: -Decimal::ONE,
            ..a.clone()
        },
        CorporateAction {
            cash_dividend_per_unit: Decimal::ZERO,
            ..a.clone()
        },
        CorporateAction {
            action_kind: ActionKind::Ordinary,
            rights_ratio: Decimal::new(3, 1),
            rights_price: 5.into(),
            ..a.clone()
        },
        CorporateAction {
            action_kind: ActionKind::RightsIssue,
            rights_ratio: Decimal::new(3, 1),
            rights_price: Decimal::ZERO,
            ..a
        },
    ] {
        assert!(bad.validate().is_err());
    }
    let rows: Vec<_> = (0..65_537)
        .map(|i| DailyBar {
            security_id: format!("{:06}.SH", 600000 + i / 300).parse().unwrap(),
            trade_date: TradeDate::from_days_since_epoch(date.days_since_epoch() + i % 300)
                .unwrap(),
            ..bar(date)
        })
        .collect();
    write_daily_bar_parquet(&p, 2024, &rows).unwrap();
    assert_eq!(read_daily_bar_parquet(&p).unwrap(), rows);
    let dec = Decimal64(18, 4);
    schema(
        &p,
        &[
            ("security_id", Utf8),
            ("trade_date", Date32),
            ("pre_close", dec.clone()),
            ("open", dec.clone()),
            ("high", dec.clone()),
            ("low", dec.clone()),
            ("close", dec.clone()),
            ("volume", Int64),
            ("amount", dec.clone()),
            ("trade_status", Utf8),
            ("risk_status", Utf8),
            ("has_price_limit", Boolean),
            ("limit_up", dec.clone()),
            ("limit_down", dec),
        ],
    );
}
#[test]
fn projected_daily_bars_match_range_and_reject_missing_columns() {
    use arrow_array::{Date32Array, Decimal64Array, StringArray};
    let temp = Temp::new();
    let store = &temp.0;
    let a = CALENDAR_START_DATE;
    let b = d("1991-01-02");
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![a, b]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(
            bar(a).security_id,
            Board::Main,
            "A",
            a,
            None,
        )
        .unwrap()])
        .unwrap();
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(1990, vec![bar(a)]), (1991, vec![bar(b)])]),
            false,
        )
        .unwrap();
    let expected = store.read_daily_bar_range(1991, 1992).unwrap();
    let mut seen = 0;
    store
        .visit_daily_bar_columns(1991, 1992, &["close"], |batch| {
            assert_eq!(batch.num_columns(), 3);
            for i in 0..batch.num_rows() {
                let row = &expected[seen];
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(i),
                    row.security_id.to_string()
                );
                assert_eq!(
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Date32Array>()
                        .unwrap()
                        .value(i),
                    row.trade_date.days_since_epoch()
                );
                assert_eq!(
                    batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<Decimal64Array>()
                        .unwrap()
                        .value(i),
                    to_scaled_i64(row.close, PRICE_SCALE).unwrap()
                );
                seen += 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, expected.len());
    assert!(
        matches!(store.visit_daily_bar_columns(1991,1992,&["unknown"], |_|unreachable!()),Err(StoreError::InvariantViolation(msg)) if msg.contains("unknown") && msg.contains("daily_bar"))
    );
}
#[test]
fn references_atomicity_frozen_partitions_and_gc() {
    let temp = Temp::new();
    let store = &temp.0;
    let a = CALENDAR_START_DATE;
    let b = d("1991-01-02");
    let end = b.next_day().unwrap();
    let cal = TradingCalendar::new(vec![a, b, end]).unwrap();
    let security = SecurityInfo::stock(bar(a).security_id, Board::Main, "A", a, Some(end)).unwrap();
    let parts = BTreeMap::from([(1990, vec![bar(a)]), (1991, vec![bar(b)])]);
    assert!(store.publish_market_tables(&[], &parts, false).is_err());
    store.publish_trading_calendar(&cal).unwrap();
    store.publish_security_info(&[security]).unwrap();
    let old = store
        .publish_market_tables(&[action(b)], &parts, false)
        .unwrap();
    assert_eq!(store.verify_corporate_action().unwrap(), [action(b)]);
    assert_eq!(store.read_daily_bar_range(1991, 1992).unwrap(), [bar(b)]);
    for bad in [
        DailyBar {
            security_id: "600001.SH".parse().unwrap(),
            ..bar(b)
        },
        DailyBar {
            open: Decimal::new(10001, 3),
            ..bar(b)
        },
        bar(end),
        bar(b.next_day().unwrap().next_day().unwrap()),
    ] {
        assert!(
            store
                .publish_market_tables(&[], &BTreeMap::from([(1991, vec![bad])]), false)
                .is_err()
        );
    }
    assert!(
        store
            .publish_market_tables(&[action(end)], &parts, false)
            .is_err()
    );
    assert_eq!(store.read_manifest().unwrap(), old);
    let changed = DailyBar {
        volume: 200,
        ..bar(b)
    };
    let updated = store
        .publish_market_tables(&[], &BTreeMap::from([(1991, vec![changed.clone()])]), false)
        .unwrap();
    assert_eq!(store.verify_daily_bar().unwrap(), [bar(a), changed]);
    let before = old.tables.daily_bar.unwrap().partitions;
    let after = updated.tables.daily_bar.unwrap().partitions;
    assert_eq!(before[0], after[0]);
    assert_ne!(before[1], after[1]);
    let report = gc_unreferenced_parquet(store.root(), 0, Duration::ZERO).unwrap();
    assert_eq!((report.deleted_parquet_files, report.freed_bytes), (0, 0));
    assert!(store.root().join(&before[1].path).is_file());
    fs::write(store.root().join(&before[0].path), b"bad").unwrap();
    assert_eq!(store.read_daily_bar_year(1991).unwrap().len(), 1);
    assert!(
        store
            .publish_market_tables(&[], &BTreeMap::new(), false)
            .is_err()
    );
}
