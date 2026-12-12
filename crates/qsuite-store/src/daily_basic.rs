use std::path::Path;

use qsuite_core::{DailyBasic, Decimal, SecurityId, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{PartitionedDataset, dataset_codec, non_negative, validate_rows},
};

pub const DAILY_BASIC_TABLE_STEM: &str = "daily_basic";
pub const DAILY_BASIC_DIR: &str = "data/daily_basic";

dataset_codec!(DailyBasic, read_daily_basic_parquet, write_daily_basic_parquet, validate_daily_basic_table, {
    security_id: id,
    trade_date: date,
    turnover_rate: ratio,
    turnover_rate_f: ratio,
    pe: opt_money,
    pe_ttm: opt_money,
    pb: opt_money,
    ps: opt_money,
    ps_ttm: opt_money,
    dv_ratio: ratio,
    dv_ttm: ratio,
    free_share: opt_int,
});

pub fn validate_daily_basic_table(rows: &[DailyBasic]) -> Result<(), StoreError> {
    validate_rows(
        DAILY_BASIC_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            non_negative(
                [
                    ("turnover_rate", row.turnover_rate),
                    ("turnover_rate_f", row.turnover_rate_f),
                    ("dv_ratio", row.dv_ratio),
                    ("dv_ttm", row.dv_ttm),
                ],
                Decimal::ZERO,
            )?;
            non_negative([("free_share", row.free_share)], 0)
        },
    )
}

impl PartitionedDataset for DailyBasic {
    const NAME: &'static str = DAILY_BASIC_TABLE_STEM;
    const DIR: &'static str = DAILY_BASIC_DIR;
    const START_DATE: Option<(i32, u8, u8)> = Some((2005, 1, 4));

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.trade_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_daily_basic_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_daily_basic_parquet(path, rows)
    }
}
