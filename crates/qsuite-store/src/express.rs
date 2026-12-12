use qsuite_core::Express;

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, validate_rows},
    phase2::{announcement_table, validate_update_flag},
};

pub const EXPRESS_TABLE_STEM: &str = "express";

dataset_codec!(Express, read_express_parquet, write_express_parquet, validate_express_table, {
    security_id: id,
    end_date: date,
    ann_date: date,
    revenue: opt_money,
    operate_profit: opt_money,
    total_profit: opt_money,
    n_income: opt_money,
    total_assets: opt_money,
    equity_attr_p: opt_money,
    diluted_eps: opt_money,
    bps: opt_money,
    diluted_roe: ratio,
    update_flag: flag,
});

announcement_table!(Express, EXPRESS_TABLE_STEM, read_express_parquet);

pub fn validate_express_table(rows: &[Express]) -> Result<(), StoreError> {
    validate_rows(
        EXPRESS_TABLE_STEM,
        rows,
        |row| (row.security_id, row.end_date, row.ann_date),
        |row| validate_update_flag(EXPRESS_TABLE_STEM, row.update_flag),
    )
}
