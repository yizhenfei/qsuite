use std::path::Path;

use qsuite_core::{Decimal, MarginTrading, SecurityId, SecurityType, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{PartitionedDataset, dataset_codec, non_negative, validate_rows},
};

pub const MARGIN_TRADING_TABLE_STEM: &str = "margin_trading";
pub const MARGIN_TRADING_DIR: &str = "data/margin_trading";

dataset_codec!(MarginTrading, read_margin_trading_parquet, write_margin_trading_parquet, validate_margin_trading_table, {
    security_id: id,
    trade_date: date,
    margin_balance: money,
    margin_buy: money,
    margin_repay: opt_money,
    short_balance: opt_money,
    short_volume: int,
    short_sell_volume: int,
    short_repay_volume: opt_int,
});

pub fn validate_margin_trading_table(rows: &[MarginTrading]) -> Result<(), StoreError> {
    validate_rows(
        MARGIN_TRADING_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            non_negative(
                [
                    ("margin_balance", Some(row.margin_balance)),
                    ("margin_buy", Some(row.margin_buy)),
                    ("margin_repay", row.margin_repay),
                    ("short_balance", row.short_balance),
                ],
                Decimal::ZERO,
            )?;
            non_negative(
                [
                    ("short_volume", Some(row.short_volume)),
                    ("short_sell_volume", Some(row.short_sell_volume)),
                    ("short_repay_volume", row.short_repay_volume),
                ],
                0,
            )
        },
    )
}

impl PartitionedDataset for MarginTrading {
    const NAME: &'static str = MARGIN_TRADING_TABLE_STEM;
    const DIR: &'static str = MARGIN_TRADING_DIR;
    const START_DATE: Option<(i32, u8, u8)> = Some((2010, 3, 31));
    const SECURITY_TYPES: &'static [SecurityType] = &[SecurityType::Stock, SecurityType::Etf];

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.trade_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_margin_trading_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_margin_trading_parquet(path, rows)
    }
}
