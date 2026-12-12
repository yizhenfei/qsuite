use std::path::Path;

use qsuite_core::{FundShare, SecurityId, SecurityType, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{PartitionedDataset, dataset_codec, non_negative, validate_rows},
};

pub const FUND_SHARE_TABLE_STEM: &str = "fund_share";
pub const FUND_SHARE_DIR: &str = "data/fund_share";
const START_DATE: (i32, u8, u8) = (2010, 1, 4);

dataset_codec!(FundShare, read_fund_share_parquet, write_fund_share_parquet, validate_fund_share_table, {
    security_id: id,
    trade_date: date,
    fund_share: int,
});

pub fn validate_fund_share_table(rows: &[FundShare]) -> Result<(), StoreError> {
    validate_rows(
        FUND_SHARE_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            if row.trade_date.to_ymd() < START_DATE {
                return Err(StoreError::InvariantViolation(format!(
                    "fund_share trade_date {} precedes 2010-01-04",
                    row.trade_date
                )));
            }
            non_negative([("fund_share", Some(row.fund_share))], 0)
        },
    )
}

impl PartitionedDataset for FundShare {
    const NAME: &'static str = FUND_SHARE_TABLE_STEM;
    const DIR: &'static str = FUND_SHARE_DIR;
    const START_DATE: Option<(i32, u8, u8)> = Some(START_DATE);
    const SECURITY_TYPES: &'static [SecurityType] = &[SecurityType::Etf];

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.trade_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_fund_share_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_fund_share_parquet(path, rows)
    }
}
