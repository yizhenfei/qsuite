use super::*;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use qsuite_core::cne5::Cne5ReturnKind;
use std::fs::File;

fn exposure() -> Cne5ExposureRow {
    Cne5ExposureRow {
        security_id: "600000.SH".parse().unwrap(),
        trade_date: TradeDate::from_ymd(2024, 6, 3).unwrap(),
        styles: [-5.0, -4.0, -3.0, -2.0, -1.0, 0.0, 1.0, 2.0, 3.0, 5.0],
        sector_code: SECTOR_CODES[0],
        in_est_universe: true,
        est_weight: 1.0,
        specific_ret_c2c: Some(-0.001),
        specific_ret_o2o: None,
    }
}

fn factor_return() -> Cne5FactorReturnRow {
    Cne5FactorReturnRow {
        trade_date: exposure().trade_date,
        ret_kind: Cne5ReturnKind::C2c,
        country: 0.003,
        styles: exposure().styles.map(f64::from),
        industries: SECTOR_CODES.map(f64::from),
        r2: 0.1,
        adj_r2: -0.02,
        sample_count: 100,
    }
}

fn batch(path: &Path) -> RecordBatch {
    ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

fn replace_strings(path: &Path, data: &RecordBatch, name: &str, values: Vec<&str>) {
    let mut columns = data.columns().to_vec();
    columns[data.schema().index_of(name).unwrap()] = Arc::new(StringArray::from(values));
    write_columns(path, data.schema().as_ref().clone(), columns).unwrap();
}

#[test]
fn exposures_preserve_style_order_unknown_sector_and_nullable_returns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exposure.parquet");
    let rows = [
        exposure(),
        Cne5ExposureRow {
            trade_date: TradeDate::from_ymd(2024, 6, 4).unwrap(),
            sector_code: 0,
            in_est_universe: false,
            est_weight: 0.0,
            specific_ret_c2c: None,
            specific_ret_o2o: Some(0.0),
            ..exposure()
        },
    ];
    write_cne5_exposure_parquet(&path, &rows).unwrap();
    assert_eq!(read_cne5_exposure_parquet(&path).unwrap(), rows);
    let data = batch(&path);
    let sectors = column::<StringArray>(&data, "sector_code").unwrap();
    assert_eq!(sectors.value(0), SECTOR_CODES[0].to_string());
    assert_eq!(sectors.value(1), "0");
    for (i, name) in STYLE_NAMES.into_iter().enumerate() {
        assert_eq!(data.schema().field(i + 2).name(), name);
        assert_eq!(data.column(i + 2).data_type(), &DataType::Float32);
    }
    assert!(read_cne5_factor_return_parquet(&path).is_err());
    for invalid in ["00", "000000", "+0", "+801010", "0801010", "999999", "abc"] {
        replace_strings(&path, &data, "sector_code", vec![sectors.value(0), invalid]);
        assert!(
            matches!(read_cne5_exposure_parquet(&path), Err(InvariantViolation(message)) if message.contains("sector_code")),
            "{invalid}"
        );
    }
}

#[test]
fn factor_returns_preserve_both_kinds_and_validate_each_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("returns.parquet");
    let rows = [
        factor_return(),
        Cne5FactorReturnRow {
            ret_kind: Cne5ReturnKind::O2o,
            ..factor_return()
        },
    ];
    write_cne5_factor_return_parquet(&path, &rows).unwrap();
    assert_eq!(read_cne5_factor_return_parquet(&path).unwrap(), rows);
    let data = batch(&path);
    assert_eq!(
        column::<StringArray>(&data, "cne5_spec_version")
            .unwrap()
            .value(1),
        SPEC_VERSION
    );
    for (i, code) in SECTOR_CODES.iter().enumerate() {
        assert_eq!(
            data.schema().field(4 + STYLE_NAMES.len() + i).name(),
            &format!("ind_{code}")
        );
    }
    replace_strings(
        &path,
        &data,
        "cne5_spec_version",
        vec![SPEC_VERSION, "other"],
    );
    assert!(
        matches!(read_cne5_factor_return_parquet(&path), Err(InvariantViolation(message)) if message.contains("cne5_spec_version"))
    );
    replace_strings(&path, &data, "ret_kind", vec!["c2c", "unknown"]);
    assert!(
        matches!(read_cne5_factor_return_parquet(&path), Err(InvariantViolation(message)) if message.contains("unknown"))
    );
    replace_strings(&path, &data, "ret_kind", vec!["o2o", "c2c"]);
    assert!(
        matches!(read_cne5_factor_return_parquet(&path), Err(InvariantViolation(message)) if message.contains("unordered"))
    );
}

#[test]
fn exposure_validation_rejects_invalid_weights_sectors_and_values_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("invalid.parquet");
    let row = exposure();
    assert!(write_cne5_exposure_parquet(&path, &[row, row]).is_err());
    let invalid_sector = Cne5ExposureRow {
        sector_code: 123456,
        ..row
    };
    let InvariantViolation(reason) =
        write_cne5_exposure_parquet(&path, &[invalid_sector]).unwrap_err()
    else {
        panic!("expected invalid sector to fail before writing");
    };
    assert_eq!(reason, "invalid CNE5 sector_code 123456");
    for (in_est_universe, est_weight) in [
        (true, 0.0),
        (true, 1.01),
        (true, f64::INFINITY),
        (false, 0.1),
        (false, -0.1),
        (false, f64::NAN),
    ] {
        assert!(
            write_cne5_exposure_parquet(
                &path,
                &[Cne5ExposureRow {
                    in_est_universe,
                    est_weight,
                    ..row
                }]
            )
            .is_err()
        );
    }
    for invalid in [
        Cne5ExposureRow {
            sector_code: 0,
            ..row
        },
        Cne5ExposureRow {
            styles: [f32::NAN; STYLE_NAMES.len()],
            ..row
        },
        Cne5ExposureRow {
            styles: [-5.1; STYLE_NAMES.len()],
            ..row
        },
        Cne5ExposureRow {
            styles: [5.1; STYLE_NAMES.len()],
            ..row
        },
        Cne5ExposureRow {
            specific_ret_c2c: Some(f64::NAN),
            ..row
        },
        Cne5ExposureRow {
            specific_ret_o2o: Some(f64::NEG_INFINITY),
            ..row
        },
    ] {
        assert!(write_cne5_exposure_parquet(&path, &[invalid]).is_err());
    }
    assert!(!path.exists());
}

#[test]
fn factor_return_validation_rejects_invalid_sample_and_non_finite_values() {
    let row = factor_return();
    assert!(validate_factor_returns(&[row, row]).is_err());
    validate_factor_returns(&[Cne5FactorReturnRow {
        sample_count: 100,
        ..row
    }])
    .unwrap();
    let InvariantViolation(reason) = validate_factor_returns(&[Cne5FactorReturnRow {
        sample_count: 99,
        ..row
    }])
    .unwrap_err() else {
        panic!("expected sample size violation");
    };
    assert_eq!(reason, "invalid CNE5 sample_count 99");
    for invalid in [
        Cne5FactorReturnRow {
            country: f64::NAN,
            ..row
        },
        Cne5FactorReturnRow {
            r2: f64::INFINITY,
            ..row
        },
        Cne5FactorReturnRow {
            adj_r2: f64::NAN,
            ..row
        },
        Cne5FactorReturnRow {
            styles: [f64::NAN; STYLE_NAMES.len()],
            ..row
        },
        Cne5FactorReturnRow {
            industries: [f64::INFINITY; SECTOR_CODES.len()],
            ..row
        },
    ] {
        assert!(validate_factor_returns(&[invalid]).is_err());
    }
}
