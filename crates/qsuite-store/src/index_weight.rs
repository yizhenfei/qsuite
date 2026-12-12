use std::path::Path;

use qsuite_core::{
    Decimal, IndexWeight, PHASE2_WEIGHT_INDICES, SecurityId, TradeDate, TradingCalendar,
};

use crate::{
    StoreError,
    dataset_codec::{check_trade_date, dataset_codec, validate_rows},
    phase2::Phase2Table,
};

pub const INDEX_WEIGHT_TABLE_STEM: &str = "index_weight";

dataset_codec!(IndexWeight, read_index_weight_parquet, write_index_weight_parquet, validate_index_weight_table, {
    index_id: id,
    trade_date: date,
    security_id: id,
    weight: required_ratio,
});

pub fn validate_index_weight_table(rows: &[IndexWeight]) -> Result<(), StoreError> {
    let indices = PHASE2_WEIGHT_INDICES
        .iter()
        .map(|code| code.parse::<SecurityId>())
        .collect::<Result<Vec<_>, _>>()?;
    validate_rows(
        INDEX_WEIGHT_TABLE_STEM,
        rows,
        |row| (row.index_id, row.trade_date, row.security_id),
        |row| {
            if !indices.contains(&row.index_id) {
                return Err(StoreError::InvariantViolation(format!(
                    "index_weight has unsupported index_id {}",
                    row.index_id
                )));
            }
            if !(Decimal::ZERO..=Decimal::ONE).contains(&row.weight) {
                return Err(StoreError::InvariantViolation(format!(
                    "index_weight weight {} must be between 0 and 1",
                    row.weight
                )));
            }
            Ok(())
        },
    )
}

impl Phase2Table for IndexWeight {
    const NAME: &'static str = INDEX_WEIGHT_TABLE_STEM;

    fn read(path: &Path) -> Result<Vec<Self>, StoreError> {
        read_index_weight_parquet(path)
    }

    fn security_id(&self) -> SecurityId {
        self.security_id
    }

    fn validate_date(&self, calendar: &TradingCalendar, _: TradeDate) -> Result<(), StoreError> {
        check_trade_date(Self::NAME, self.security_id, self.trade_date, calendar)
    }
}
