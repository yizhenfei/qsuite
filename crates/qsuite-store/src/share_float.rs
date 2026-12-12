use qsuite_core::{Decimal, ShareFloat};

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, non_negative, validate_rows},
    phase2::announcement_table,
};

pub const SHARE_FLOAT_TABLE_STEM: &str = "share_float";

dataset_codec!(ShareFloat, read_share_float_parquet, write_share_float_parquet, validate_share_float_table, {
    security_id: id,
    float_date: date,
    ann_date: date,
    float_share: int,
    float_ratio: ratio,
});

announcement_table!(ShareFloat, SHARE_FLOAT_TABLE_STEM, read_share_float_parquet);

pub fn validate_share_float_table(rows: &[ShareFloat]) -> Result<(), StoreError> {
    validate_rows(
        SHARE_FLOAT_TABLE_STEM,
        rows,
        |row| (row.security_id, row.float_date, row.ann_date),
        |row| {
            non_negative([("float_share", Some(row.float_share))], 0)?;
            non_negative([("float_ratio", row.float_ratio)], Decimal::ZERO)
        },
    )
}
