use std::{collections::HashSet, path::Path, sync::Arc};

use arrow_array::{Date32Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{OwnershipType, SecurityInfo, SecurityOwnership, SecurityType, TradeDate};

use crate::{
    COL_IN_DATE, COL_OUT_DATE, COL_SECURITY_ID, StoreError,
    security_info::{column, optional, read_rows, write_columns},
};

pub const SECURITY_OWNERSHIP_TABLE_STEM: &str = "security_ownership";
pub const COL_OWNERSHIP_TYPE: &str = "ownership_type";
pub const COL_CONTROLLER_NAME: &str = "controller_name";

fn schema() -> Schema {
    use DataType::{Date32, Utf8};
    Schema::new(vec![
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_IN_DATE, Date32, false),
        Field::new(COL_OUT_DATE, Date32, true),
        Field::new(COL_OWNERSHIP_TYPE, Utf8, false),
        Field::new(COL_CONTROLLER_NAME, Utf8, false),
    ])
}

pub fn validate_security_ownership_table(rows: &[SecurityOwnership]) -> Result<(), StoreError> {
    for row in rows {
        row.validate()?;
    }
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if a.security_id > b.security_id
            || (a.security_id == b.security_id && a.out_date.is_none_or(|end| end > b.in_date))
        {
            return Err(StoreError::InvariantViolation(format!(
                "unordered or overlapping ownership intervals at {}",
                b.security_id
            )));
        }
    }
    Ok(())
}

pub fn validate_security_ownership_against_refs(
    rows: &[SecurityOwnership],
    securities: &[SecurityInfo],
    latest_trade_date: Option<TradeDate>,
) -> Result<(), StoreError> {
    validate_security_ownership_table(rows)?;
    let stocks: HashSet<_> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| s.security_id)
        .collect();
    for row in rows {
        if !stocks.contains(&row.security_id) {
            return Err(StoreError::InvariantViolation(format!(
                "ownership references missing stock {}",
                row.security_id
            )));
        }
        if let Some(max_date) = latest_trade_date
            && row.in_date > max_date
        {
            return Err(StoreError::InvariantViolation(format!(
                "ownership {} in_date {} > latest_trade_date {max_date}",
                row.security_id, row.in_date
            )));
        }
    }
    Ok(())
}

pub fn write_security_ownership_parquet(
    path: &Path,
    rows: &[SecurityOwnership],
) -> Result<(), StoreError> {
    validate_security_ownership_table(rows)?;
    write_columns(
        path,
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.security_id.to_string()),
            )),
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.in_date.days_since_epoch()),
            )),
            Arc::new(Date32Array::from_iter(
                rows.iter()
                    .map(|r| r.out_date.map(TradeDate::days_since_epoch)),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.ownership_type.as_parquet_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.controller_name.as_str()),
            )),
        ],
    )
}

pub fn read_security_ownership_parquet(path: &Path) -> Result<Vec<SecurityOwnership>, StoreError> {
    read_rows(
        path,
        schema(),
        |batch, rows| {
            let ids = column::<StringArray>(batch, COL_SECURITY_ID)?;
            let starts = column::<Date32Array>(batch, COL_IN_DATE)?;
            let ends = column::<Date32Array>(batch, COL_OUT_DATE)?;
            let kinds = column::<StringArray>(batch, COL_OWNERSHIP_TYPE)?;
            let controllers = column::<StringArray>(batch, COL_CONTROLLER_NAME)?;
            for i in 0..batch.num_rows() {
                rows.push(SecurityOwnership {
                    security_id: ids.value(i).parse()?,
                    in_date: TradeDate::from_days_since_epoch(starts.value(i))?,
                    out_date: optional(ends, i)
                        .map(TradeDate::from_days_since_epoch)
                        .transpose()?,
                    ownership_type: OwnershipType::from_parquet_str(kinds.value(i))?,
                    controller_name: controllers.value(i).into(),
                });
            }
            Ok(())
        },
        validate_security_ownership_table,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{Board, SecurityId, TradingCalendar};

    fn stock(code: &str) -> SecurityInfo {
        SecurityInfo::stock(
            SecurityId::parse(code).unwrap(),
            Board::Main,
            "格力电器",
            "1996-11-18".parse().unwrap(),
            None,
        )
        .unwrap()
    }

    #[test]
    fn ownership_parquet_round_trip_and_validations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("security_ownership.parquet");
        let id = SecurityId::parse("000651.SZ").unwrap();
        let rows = vec![
            SecurityOwnership {
                security_id: id,
                in_date: "2010-01-04".parse().unwrap(),
                out_date: Some("2020-02-04".parse().unwrap()),
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "珠海市国资委".into(),
            },
            SecurityOwnership {
                security_id: id,
                in_date: "2020-02-04".parse().unwrap(),
                out_date: None,
                ownership_type: OwnershipType::NoController,
                controller_name: String::new(),
            },
        ];
        write_security_ownership_parquet(&path, &rows).unwrap();
        assert_eq!(read_security_ownership_parquet(&path).unwrap(), rows);

        // Overlapping intervals rejected.
        let mut overlap = rows.clone();
        overlap[0].out_date = Some("2020-02-05".parse().unwrap());
        assert!(validate_security_ownership_table(&overlap).is_err());

        // Unordered securities rejected.
        let mut unordered = rows.clone();
        unordered[0].security_id = SecurityId::parse("600519.SH").unwrap();
        assert!(validate_security_ownership_table(&unordered).is_err());

        // Missing stock reference rejected.
        assert!(
            validate_security_ownership_against_refs(&rows, &[stock("000001.SZ")], None).is_err()
        );

        // Future in_date rejected.
        assert!(
            validate_security_ownership_against_refs(
                &rows,
                &[stock("000651.SZ")],
                Some("2020-02-03".parse().unwrap())
            )
            .is_err()
        );

        assert!(
            validate_security_ownership_against_refs(
                &rows,
                &[stock("000651.SZ")],
                Some("2020-02-04".parse().unwrap())
            )
            .is_ok()
        );

        // Publish / verify / retain via DataStore.
        let store = crate::DataStore::new(dir.path().join("market"));
        let cal = TradingCalendar::new(vec![
            qsuite_core::CALENDAR_START_DATE,
            "2010-01-04".parse().unwrap(),
            "2020-02-04".parse().unwrap(),
        ])
        .unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        store.publish_security_info(&[stock("000651.SZ")]).unwrap();
        store.publish_security_ownership(&rows).unwrap();
        assert_eq!(store.read_security_ownership().unwrap(), rows);
        assert_eq!(store.verify_security_ownership().unwrap(), rows);
        let manifest = store.read_manifest().unwrap();
        assert!(manifest.tables.security_ownership.is_some());
        assert!(
            manifest
                .referenced_files()
                .iter()
                .any(|(p, _, _)| p.contains("security_ownership"))
        );
        // Full snapshot verify and retained validation paths.
        let report = store.inspect_snapshot(&manifest).unwrap();
        assert!(
            report
                .tables
                .iter()
                .any(|t| t.name == SECURITY_OWNERSHIP_TABLE_STEM && t.row_count == 2)
        );
        let d2: TradeDate = "2020-02-04".parse().unwrap();
        store
            .validate_retained_ownership(&manifest, &[stock("000651.SZ")], d2)
            .unwrap();
        let d_before: TradeDate = "2020-02-03".parse().unwrap();
        assert!(
            store
                .validate_retained_ownership(&manifest, &[stock("000651.SZ")], d_before)
                .is_err()
        );
    }
}
