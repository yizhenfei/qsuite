use qsuite_core::HolderNumber;

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, validate_rows},
    phase2::announcement_table,
};

pub const HOLDER_NUMBER_TABLE_STEM: &str = "holder_number";

dataset_codec!(HolderNumber, read_holder_number_parquet, write_holder_number_parquet, validate_holder_number_table, {
    security_id: id,
    end_date: date,
    ann_date: date,
    holder_num: int,
});

announcement_table!(
    HolderNumber,
    HOLDER_NUMBER_TABLE_STEM,
    read_holder_number_parquet
);

pub fn validate_holder_number_table(rows: &[HolderNumber]) -> Result<(), StoreError> {
    validate_rows(
        HOLDER_NUMBER_TABLE_STEM,
        rows,
        |row| (row.security_id, row.end_date, row.ann_date),
        |row| {
            if row.holder_num <= 0 {
                return Err(StoreError::InvariantViolation(
                    "holder_number holder_num must be positive".into(),
                ));
            }
            Ok(())
        },
    )
}
