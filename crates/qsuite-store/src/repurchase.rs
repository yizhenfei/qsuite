use qsuite_core::{Decimal, Repurchase};

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, non_negative, validate_rows},
    phase2::announcement_table,
};

pub const REPURCHASE_TABLE_STEM: &str = "repurchase";

dataset_codec!(Repurchase, read_repurchase_parquet, write_repurchase_parquet, validate_repurchase_table, {
    security_id: id,
    ann_date: date,
    end_date: opt_date,
    proc: string,
    vol: opt_int,
    amount: opt_money,
    high_limit: opt_money,
    low_limit: opt_money,
});

announcement_table!(Repurchase, REPURCHASE_TABLE_STEM, read_repurchase_parquet);

pub fn validate_repurchase_table(rows: &[Repurchase]) -> Result<(), StoreError> {
    validate_rows(
        REPURCHASE_TABLE_STEM,
        rows,
        |row| (row.security_id, row.ann_date, row.proc.as_str()),
        |row| {
            non_negative([("vol", row.vol)], 0)?;
            non_negative(
                [
                    ("amount", row.amount),
                    ("high_limit", row.high_limit),
                    ("low_limit", row.low_limit),
                ],
                Decimal::ZERO,
            )
        },
    )
}
