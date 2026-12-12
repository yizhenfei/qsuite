use std::path::Path;

use qsuite_core::{Decimal, PledgeStat, SecurityId, TradeDate, TradingCalendar};

use crate::{
    StoreError,
    dataset_codec::{
        PartitionedDataset, check_latest_date, dataset_codec, non_negative, validate_rows,
    },
};

pub const PLEDGE_STAT_TABLE_STEM: &str = "pledge_stat";
pub const PLEDGE_STAT_DIR: &str = "data/pledge_stat";

dataset_codec!(PledgeStat, read_pledge_stat_parquet, write_pledge_stat_parquet, validate_pledge_stat_table, {
    security_id: id,
    end_date: date,
    pledge_count: flag,
    unrest_pledge: int,
    rest_pledge: int,
    total_share: int,
    pledge_ratio: required_ratio,
});

pub fn validate_pledge_stat_table(rows: &[PledgeStat]) -> Result<(), StoreError> {
    validate_rows(
        PLEDGE_STAT_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            non_negative([("pledge_count", Some(row.pledge_count))], 0)?;
            non_negative(
                [
                    ("unrest_pledge", Some(row.unrest_pledge)),
                    ("rest_pledge", Some(row.rest_pledge)),
                    ("total_share", Some(row.total_share)),
                ],
                0,
            )?;
            non_negative([("pledge_ratio", Some(row.pledge_ratio))], Decimal::ZERO)
        },
    )
}

impl PartitionedDataset for PledgeStat {
    const NAME: &'static str = PLEDGE_STAT_TABLE_STEM;
    const DIR: &'static str = PLEDGE_STAT_DIR;
    const DATE_COLUMN: &'static str = "end_date";

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.end_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_pledge_stat_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_pledge_stat_parquet(path, rows)
    }

    fn validate_date(
        id: SecurityId,
        date: TradeDate,
        _: &TradingCalendar,
        latest: TradeDate,
    ) -> Result<(), StoreError> {
        check_latest_date(Self::NAME, id, Self::DATE_COLUMN, date, latest)
    }
}
