use crate::{
    COL_SECURITY_ID, COL_TRADE_DATE, StoreError,
    security_info::{column, read_rows, write_columns},
};
use arrow_array::{ArrayRef, Date32Array, Decimal64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{
    DECIMAL_PRECISION, Decimal, EtfNav, PRICE_SCALE, SecurityInfo, SecurityType, TradeDate,
    TradingCalendar, from_scaled_i64, to_scaled_i64,
};
use std::{collections::HashSet, path::Path, sync::Arc};

pub const ETF_NAV_TABLE_STEM: &str = "etf_nav";
pub const COL_UNIT_NAV: &str = "unit_nav";
pub const COL_ACC_NAV: &str = "acc_nav";

const PRECISION: u8 = DECIMAL_PRECISION as u8;
const SCALE: i8 = PRICE_SCALE as i8;

fn schema() -> Schema {
    use DataType::{Date32, Decimal64, Utf8};
    Schema::new(vec![
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_TRADE_DATE, Date32, false),
        Field::new(COL_UNIT_NAV, Decimal64(PRECISION, SCALE), false),
        Field::new(COL_ACC_NAV, Decimal64(PRECISION, SCALE), false),
    ])
}

pub fn validate_etf_nav_table(rows: &[EtfNav]) -> Result<(), StoreError> {
    for row in rows {
        row.validate()?;
    }
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if (a.security_id, a.trade_date) >= (b.security_id, b.trade_date) {
            return Err(StoreError::InvariantViolation(format!(
                "unordered or duplicate etf_nav key {} {}",
                b.security_id, b.trade_date
            )));
        }
    }
    Ok(())
}

pub fn validate_etf_nav_against_refs(
    rows: &[EtfNav],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_etf_nav_table(rows)?;
    let etfs: HashSet<_> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Etf)
        .map(|s| s.security_id)
        .collect();
    for row in rows {
        if !etfs.contains(&row.security_id) {
            return Err(StoreError::InvariantViolation(format!(
                "etf_nav references missing ETF {}",
                row.security_id
            )));
        }
        if !calendar.contains(row.trade_date) {
            return Err(StoreError::InvariantViolation(format!(
                "etf_nav trade_date {} for {} outside trading calendar through {}",
                row.trade_date,
                row.security_id,
                calendar.last()
            )));
        }
    }
    Ok(())
}

pub fn write_etf_nav_parquet(path: &Path, rows: &[EtfNav]) -> Result<(), StoreError> {
    validate_etf_nav_table(rows)?;
    let decimal = |field: fn(&EtfNav) -> Decimal| -> Result<ArrayRef, StoreError> {
        let values = rows
            .iter()
            .map(|row| to_scaled_i64(field(row), PRICE_SCALE))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(
            Decimal64Array::from(values).with_precision_and_scale(PRECISION, SCALE)?,
        ))
    };
    write_columns(
        path,
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.security_id.to_string()),
            )),
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.trade_date.days_since_epoch()),
            )),
            decimal(|row| row.unit_nav)?,
            decimal(|row| row.acc_nav)?,
        ],
    )
}

pub fn read_etf_nav_parquet(path: &Path) -> Result<Vec<EtfNav>, StoreError> {
    read_rows(
        path,
        schema(),
        |batch, rows| {
            let ids = column::<StringArray>(batch, COL_SECURITY_ID)?;
            let dates = column::<Date32Array>(batch, COL_TRADE_DATE)?;
            let units = column::<Decimal64Array>(batch, COL_UNIT_NAV)?;
            let accumulated = column::<Decimal64Array>(batch, COL_ACC_NAV)?;
            for i in 0..batch.num_rows() {
                rows.push(EtfNav {
                    security_id: ids.value(i).parse()?,
                    trade_date: TradeDate::from_days_since_epoch(dates.value(i))?,
                    unit_nav: from_scaled_i64(units.value(i), PRICE_SCALE)?,
                    acc_nav: from_scaled_i64(accumulated.value(i), PRICE_SCALE)?,
                });
            }
            Ok(())
        },
        validate_etf_nav_table,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DataStore;
    use qsuite_core::{Board, CALENDAR_START_DATE, SettlementCycle};

    #[test]
    fn publish_enforces_nav_keys_and_references_and_verify_checks_hash() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let first: TradeDate = "2024-01-05".parse().unwrap();
        let last: TradeDate = "2024-01-08".parse().unwrap();
        let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, first, last]).unwrap();
        let row = EtfNav {
            security_id: "510300.SH".parse().unwrap(),
            trade_date: first,
            unit_nav: "1.2345".parse().unwrap(),
            acc_nav: "2.3456".parse().unwrap(),
        };
        let etf = SecurityInfo::etf(row.security_id, "ETF", first, None, SettlementCycle::TPlus1)
            .unwrap();
        let stock = SecurityInfo::stock(
            "600000.SH".parse().unwrap(),
            Board::Main,
            "Stock",
            first,
            None,
        )
        .unwrap();
        store.publish_trading_calendar(&calendar).unwrap();
        store.publish_security_info(&[etf, stock.clone()]).unwrap();

        let later = EtfNav {
            trade_date: last,
            ..row.clone()
        };
        let manifest = store
            .publish_etf_nav(&[row.clone(), later.clone()])
            .unwrap();
        for invalid in [
            vec![row.clone(), row.clone()],
            vec![later, row.clone()],
            vec![EtfNav {
                security_id: stock.security_id,
                ..row.clone()
            }],
            vec![EtfNav {
                trade_date: first.next_day().unwrap(),
                ..row.clone()
            }],
            vec![EtfNav {
                trade_date: last.next_day().unwrap(),
                ..row
            }],
        ] {
            assert!(store.publish_etf_nav(&invalid).is_err());
            assert_eq!(store.read_manifest().unwrap(), manifest);
        }
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(store.root().join(manifest.tables.etf_nav.unwrap().path))
            .unwrap();
        std::io::Write::write_all(&mut file, b"corrupt").unwrap();
        assert!(matches!(
            store.verify_etf_nav(),
            Err(StoreError::IntegrityMismatch { .. })
        ));
    }
}
