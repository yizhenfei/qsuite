use std::path::Path;

use qsuite_core::{Decimal, MoneyFlow, SecurityId, TradeDate};

use crate::{
    StoreError,
    dataset_codec::{PartitionedDataset, dataset_codec, non_negative, validate_rows},
};

pub const MONEY_FLOW_TABLE_STEM: &str = "money_flow";
pub const MONEY_FLOW_DIR: &str = "data/money_flow";

dataset_codec!(MoneyFlow, read_money_flow_parquet, write_money_flow_parquet, validate_money_flow_table, {
    security_id: id,
    trade_date: date,
    buy_sm_vol: int,
    sell_sm_vol: int,
    buy_md_vol: int,
    sell_md_vol: int,
    buy_lg_vol: int,
    sell_lg_vol: int,
    buy_elg_vol: int,
    sell_elg_vol: int,
    buy_sm_amount: money,
    sell_sm_amount: money,
    buy_md_amount: money,
    sell_md_amount: money,
    buy_lg_amount: money,
    sell_lg_amount: money,
    buy_elg_amount: money,
    sell_elg_amount: money,
    net_mf_vol: int,
    net_mf_amount: money,
});

pub fn validate_money_flow_table(rows: &[MoneyFlow]) -> Result<(), StoreError> {
    validate_rows(
        MONEY_FLOW_TABLE_STEM,
        rows,
        PartitionedDataset::key,
        |row| {
            non_negative(
                [
                    ("buy_sm_amount", Some(row.buy_sm_amount)),
                    ("sell_sm_amount", Some(row.sell_sm_amount)),
                    ("buy_md_amount", Some(row.buy_md_amount)),
                    ("sell_md_amount", Some(row.sell_md_amount)),
                    ("buy_lg_amount", Some(row.buy_lg_amount)),
                    ("sell_lg_amount", Some(row.sell_lg_amount)),
                    ("buy_elg_amount", Some(row.buy_elg_amount)),
                    ("sell_elg_amount", Some(row.sell_elg_amount)),
                ],
                Decimal::ZERO,
            )?;
            non_negative(
                [
                    ("buy_sm_vol", Some(row.buy_sm_vol)),
                    ("sell_sm_vol", Some(row.sell_sm_vol)),
                    ("buy_md_vol", Some(row.buy_md_vol)),
                    ("sell_md_vol", Some(row.sell_md_vol)),
                    ("buy_lg_vol", Some(row.buy_lg_vol)),
                    ("sell_lg_vol", Some(row.sell_lg_vol)),
                    ("buy_elg_vol", Some(row.buy_elg_vol)),
                    ("sell_elg_vol", Some(row.sell_elg_vol)),
                ],
                0,
            )
        },
    )
}

impl PartitionedDataset for MoneyFlow {
    const NAME: &'static str = MONEY_FLOW_TABLE_STEM;
    const DIR: &'static str = MONEY_FLOW_DIR;
    const START_DATE: Option<(i32, u8, u8)> = Some((2010, 1, 4));

    fn key(&self) -> (SecurityId, TradeDate) {
        (self.security_id, self.trade_date)
    }

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_money_flow_parquet(path)
    }

    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError> {
        write_money_flow_parquet(path, rows)
    }
}
