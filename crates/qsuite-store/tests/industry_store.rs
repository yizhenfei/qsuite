use arrow_array::{Date32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, LogicalType, Type},
    file::reader::{FileReader, SerializedFileReader},
};
use qsuite_core::*;
use qsuite_store::*;
use std::{
    fs::{self, File},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn row(start: &str, end: Option<&str>) -> SecurityIndustry {
    SecurityIndustry {
        security_id: "600000.SH".parse().unwrap(),
        in_date: date(start),
        out_date: end.map(date),
        sector: "银行".into(),
        industry: "股份制银行".into(),
        subindustry: "全国性股份制银行".into(),
    }
}
fn refs() -> Vec<SecurityInfo> {
    vec![
        SecurityInfo::index(
            "000300.SH".parse().unwrap(),
            "Index",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
        SecurityInfo::etf(
            "510300.SH".parse().unwrap(),
            "ETF",
            CALENDAR_START_DATE,
            None,
            SettlementCycle::TPlus0,
        )
        .unwrap(),
        SecurityInfo::stock(
            "600000.SH".parse().unwrap(),
            Board::Main,
            "A",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
    ]
}
#[test]
fn rejects_invalid_intervals_names_and_references() {
    let a = row("2000-01-01", Some("2001-01-01"));
    let b = row("2001-01-01", None);
    let refs = refs();
    for id in ["000300.SH", "510300.SH", "600001.SH"] {
        let mut r = a.clone();
        r.security_id = id.parse().unwrap();
        assert!(validate_security_industry_against_refs(&[r], &refs).is_err());
    }
    for (s, i) in [
        ("", "银行"),
        ("银行", ""),
        (" 银行", "银行"),
        ("银行", "银行 "),
        ("未分类", "其他"),
    ] {
        let mut r = a.clone();
        r.sector = s.into();
        r.industry = i.into();
        assert!(r.validate().is_err());
    }
    for name in ["", " 未分类", "银行 ", "未分类", "其他"] {
        let mut r = a.clone();
        r.subindustry = name.into();
        assert!(r.validate().is_err());
    }
    assert!(row("2000-01-01", Some("2000-01-01")).validate().is_err());
    for rows in [
        vec![b.clone(), a.clone()],
        vec![a.clone(), a.clone()],
        vec![row("2000-01-01", None), b.clone()],
        vec![row("2000-01-01", Some("2001-01-02")), b.clone()],
    ] {
        assert!(validate_security_industry_table(&rows).is_err());
    }
    validate_security_industry_against_refs(&[a, b], &refs).unwrap();
}
#[test]
fn physical_schema_publish_verify_tamper_gc() {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "qs-industry-store-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let store = DataStore::new(&root);
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, date("2024-01-02")]).unwrap(),
        )
        .unwrap();
    let rows = [
        row("2000-01-01", Some("2001-01-01")),
        row("2001-01-01", None),
    ];
    assert!(store.publish_security_industry(&rows).is_err());
    store.publish_security_info(&refs()).unwrap();
    let manifest = store.publish_security_industry(&rows).unwrap();
    assert_eq!(store.read_security_industry().unwrap(), rows);
    assert_eq!(store.verify_security_industry().unwrap(), rows);
    let path = root.join(manifest.tables.security_industry.unwrap().path);
    let file = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
    let meta = file.metadata();
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(schema.num_columns(), 6);
    for (n, (name, physical, logical, nullable)) in [
        ("security_id", Type::BYTE_ARRAY, LogicalType::String, false),
        ("in_date", Type::INT32, LogicalType::Date, false),
        ("out_date", Type::INT32, LogicalType::Date, true),
        ("sector", Type::BYTE_ARRAY, LogicalType::String, false),
        ("industry", Type::BYTE_ARRAY, LogicalType::String, false),
        ("subindustry", Type::BYTE_ARRAY, LogicalType::String, false),
    ]
    .into_iter()
    .enumerate()
    {
        let col = schema.column(n);
        assert_eq!(
            (
                col.name(),
                col.physical_type(),
                col.logical_type_ref(),
                col.max_def_level()
            ),
            (name, physical, Some(&logical), i16::from(nullable))
        );
        let chunk = meta.row_group(0).column(n);
        assert!(matches!(chunk.compression(), Compression::ZSTD(_)));
        assert!(chunk.dictionary_page_offset().is_some());
    }
    let original = fs::read(&path).unwrap();
    let pointer = fs::read(store.manifest_path()).unwrap();
    fs::write(&path, b"tamper").unwrap();
    assert!(store.verify_security_industry().is_err());
    assert!(gc_unreferenced_parquet(store.root(), 5, Duration::ZERO).is_err());
    assert!(matches!(
        store.publish_security_industry(&[]),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    fs::write(&path, original).unwrap();
    assert!(store.publish_security_industry(&[]).is_err());
    assert_eq!(fs::read(store.manifest_path()).unwrap(), pointer);
    assert_eq!(store.verify_security_industry().unwrap(), rows);
    let merged = [row("2000-01-01", None)];
    store.publish_security_industry(&merged).unwrap();
    assert_eq!(store.verify_security_industry().unwrap(), merged);
    fs::write(&path, b"tamper").unwrap();
    let report = gc_unreferenced_parquet(store.root(), usize::MAX, Duration::ZERO).unwrap();
    assert_eq!((report.deleted_parquet_files, report.freed_bytes), (0, 0));
    assert_eq!(report.pruned_manifests, 1);
    assert_eq!(fs::read(path).unwrap(), b"tamper");
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn reads_legacy_parquet_with_industry_as_subindustry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("security_industry.parquet");
    let mut expected = row("2000-01-01", None);
    expected.subindustry = expected.industry.clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new("security_id", DataType::Utf8, false),
        Field::new("in_date", DataType::Date32, false),
        Field::new("out_date", DataType::Date32, true),
        Field::new("sector", DataType::Utf8, false),
        Field::new("industry", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![expected.security_id.to_string()])),
            Arc::new(Date32Array::from(vec![expected.in_date.days_since_epoch()])),
            Arc::new(Date32Array::from(vec![None])),
            Arc::new(StringArray::from(vec![expected.sector.as_str()])),
            Arc::new(StringArray::from(vec![expected.industry.as_str()])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let expected = [expected];
    assert_eq!(read_security_industry_parquet(&path).unwrap(), expected);
    let store = DataStore::new(dir.path().join("market"));
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, date("2024-01-02")]).unwrap(),
        )
        .unwrap();
    let mut manifest = store.publish_security_info(&refs()).unwrap();
    let mut session = store.begin_publish().unwrap();
    manifest.tables.security_industry = Some(
        session
            .stage_file("data", "security_industry", 1, |stage| {
                fs::copy(&path, stage)?;
                Ok(())
            })
            .unwrap(),
    );
    session.commit(manifest).unwrap();
    let (id, pinned) = store.open_snapshot(None).unwrap();
    let missing = store.publish_security_industry(&[]).unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("600000.SH [2000-01-01, 2024-01-03)")
    );
    assert_eq!(store.current_manifest_id().unwrap(), Some(id));
    store
        .publish_security_industry(&[row("2000-01-01", None)])
        .unwrap();
    assert_eq!(pinned.verify_security_industry().unwrap(), expected);
    assert_eq!(
        store.verify_security_industry().unwrap(),
        [row("2000-01-01", None)]
    );
}
