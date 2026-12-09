use crate::{
    COL_SECURITY_ID, StoreError,
    security_info::{column, read_rows, write_columns},
};
use arrow_array::{Date32Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{SecurityInfo, SecurityType, ShareCapital, TradeDate};
use std::{collections::HashSet, path::Path, sync::Arc};

pub const SHARE_CAPITAL_TABLE_STEM: &str = "share_capital";
pub const COL_CHANGE_DATE: &str = "change_date";
pub const COL_TOTAL_SHARES: &str = "total_shares";
pub const COL_CIRCULATING_SHARES: &str = "circulating_shares";

fn schema() -> Schema {
    use DataType::{Date32, Int64, Utf8};
    Schema::new(vec![
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_CHANGE_DATE, Date32, false),
        Field::new(COL_TOTAL_SHARES, Int64, false),
        Field::new(COL_CIRCULATING_SHARES, Int64, false),
    ])
}

pub fn validate_share_capital_table(rows: &[ShareCapital]) -> Result<(), StoreError> {
    for row in rows {
        row.validate()?;
    }
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if (a.security_id, a.change_date) >= (b.security_id, b.change_date) {
            return Err(StoreError::InvariantViolation(format!(
                "unordered or duplicate share_capital key {} {}",
                b.security_id, b.change_date
            )));
        }
    }
    Ok(())
}

pub fn validate_share_capital_against_refs(
    rows: &[ShareCapital],
    securities: &[SecurityInfo],
    latest_trade_date: TradeDate,
) -> Result<(), StoreError> {
    validate_share_capital_table(rows)?;
    let stocks: HashSet<_> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| s.security_id)
        .collect();
    for row in rows {
        if !stocks.contains(&row.security_id) {
            return Err(StoreError::InvariantViolation(format!(
                "share_capital references missing stock {}",
                row.security_id
            )));
        }
        if row.change_date > latest_trade_date {
            return Err(StoreError::InvariantViolation(format!(
                "share_capital change_date {} for {} exceeds latest_trade_date {latest_trade_date}",
                row.change_date, row.security_id
            )));
        }
    }
    Ok(())
}

pub fn write_share_capital_parquet(path: &Path, rows: &[ShareCapital]) -> Result<(), StoreError> {
    validate_share_capital_table(rows)?;
    write_columns(
        path,
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.security_id.to_string()),
            )),
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.change_date.days_since_epoch()),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.total_shares),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.circulating_shares),
            )),
        ],
    )
}

pub fn read_share_capital_parquet(path: &Path) -> Result<Vec<ShareCapital>, StoreError> {
    read_rows(
        path,
        schema(),
        |batch, rows| {
            let ids = column::<StringArray>(batch, COL_SECURITY_ID)?;
            let dates = column::<Date32Array>(batch, COL_CHANGE_DATE)?;
            let totals = column::<Int64Array>(batch, COL_TOTAL_SHARES)?;
            let circulating = column::<Int64Array>(batch, COL_CIRCULATING_SHARES)?;
            for i in 0..batch.num_rows() {
                rows.push(ShareCapital {
                    security_id: ids.value(i).parse()?,
                    change_date: TradeDate::from_days_since_epoch(dates.value(i))?,
                    total_shares: totals.value(i),
                    circulating_shares: circulating.value(i),
                });
            }
            Ok(())
        },
        validate_share_capital_table,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{Board, SettlementCycle};

    fn row() -> ShareCapital {
        ShareCapital {
            security_id: "600000.SH".parse().unwrap(),
            change_date: "2024-01-02".parse().unwrap(),
            total_shares: i64::MAX,
            circulating_shares: 4_000_000_000,
        }
    }

    #[test]
    fn parquet_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("share_capital.parquet");
        let first = row();
        let second = ShareCapital {
            change_date: first.change_date.next_day().unwrap(),
            circulating_shares: 0,
            ..first.clone()
        };
        let rows = [first, second];

        write_share_capital_parquet(&path, &rows).unwrap();
        assert_eq!(read_share_capital_parquet(&path).unwrap(), rows);
    }

    #[test]
    fn rejects_unordered_and_duplicate_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("share_capital.parquet");
        let first = row();
        let later_date = ShareCapital {
            change_date: first.change_date.next_day().unwrap(),
            ..first.clone()
        };
        let later_id = ShareCapital {
            security_id: "600001.SH".parse().unwrap(),
            ..first.clone()
        };
        for rows in [
            [later_date, first.clone()],
            [later_id, first.clone()],
            [first.clone(), first],
        ] {
            let err = write_share_capital_parquet(&path, &rows).unwrap_err();
            assert!(err.to_string().contains("unordered or duplicate"));
        }
    }

    #[test]
    fn validates_stock_and_latest_date() {
        let stock_row = row();
        let latest = stock_row.change_date;
        let stock =
            SecurityInfo::stock(stock_row.security_id, Board::Main, "股票", latest, None).unwrap();
        let etf_row = ShareCapital {
            security_id: "510300.SH".parse().unwrap(),
            ..stock_row.clone()
        };
        let etf = SecurityInfo::etf(
            etf_row.security_id,
            "基金",
            latest,
            None,
            SettlementCycle::TPlus1,
        )
        .unwrap();
        let securities = [etf, stock];
        validate_share_capital_against_refs(std::slice::from_ref(&stock_row), &securities, latest)
            .unwrap();

        let missing = ShareCapital {
            security_id: "600001.SH".parse().unwrap(),
            ..stock_row.clone()
        };
        for row in [etf_row, missing] {
            let err = validate_share_capital_against_refs(&[row], &securities, latest).unwrap_err();
            assert!(err.to_string().contains("references missing stock"));
        }
        let future = ShareCapital {
            change_date: latest.next_day().unwrap(),
            ..stock_row
        };
        let err = validate_share_capital_against_refs(&[future], &securities, latest).unwrap_err();
        assert!(err.to_string().contains("exceeds latest_trade_date"));
    }
}
