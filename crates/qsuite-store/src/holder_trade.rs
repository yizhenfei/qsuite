use qsuite_core::{Decimal, HolderTrade};

use crate::{
    StoreError,
    dataset_codec::{dataset_codec, non_negative, validate_rows},
    phase2::announcement_table,
};

pub const HOLDER_TRADE_TABLE_STEM: &str = "holder_trade";

dataset_codec!(HolderTrade, read_holder_trade_parquet, write_holder_trade_parquet, validate_holder_trade_table, {
    security_id: id,
    ann_date: date,
    in_de: string,
    holder_type: string,
    change_vol: int,
    change_ratio: ratio,
    avg_price: opt_money,
});

announcement_table!(
    HolderTrade,
    HOLDER_TRADE_TABLE_STEM,
    read_holder_trade_parquet
);

pub fn validate_holder_trade_table(rows: &[HolderTrade]) -> Result<(), StoreError> {
    validate_rows(
        HOLDER_TRADE_TABLE_STEM,
        rows,
        |row| {
            (
                row.security_id,
                row.ann_date,
                row.in_de.as_str(),
                row.holder_type.as_str(),
            )
        },
        |row| {
            if !matches!(row.in_de.as_str(), "IN" | "DE") {
                return Err(StoreError::InvariantViolation(
                    "holder_trade in_de must be IN or DE".into(),
                ));
            }
            if !matches!(row.holder_type.as_str(), "G" | "P" | "C") {
                return Err(StoreError::InvariantViolation(
                    "holder_trade holder_type must be G, P or C".into(),
                ));
            }
            non_negative([("change_vol", Some(row.change_vol))], 0)?;
            non_negative(
                [
                    ("change_ratio", row.change_ratio),
                    ("avg_price", row.avg_price),
                ],
                Decimal::ZERO,
            )
        },
    )
}
