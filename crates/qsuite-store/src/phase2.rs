use std::path::Path;

use qsuite_core::{SecurityId, SecurityInfo, TradeDate, TradingCalendar};

use crate::{StoreError, dataset_codec::SecurityReferences};

pub(crate) trait Phase2Table: Sized {
    const NAME: &'static str;

    fn read(path: &Path) -> Result<Vec<Self>, StoreError>;
    fn security_id(&self) -> SecurityId;
    fn validate_date(
        &self,
        calendar: &TradingCalendar,
        latest: TradeDate,
    ) -> Result<(), StoreError>;

    fn validate_refs(
        rows: &[Self],
        calendar: &TradingCalendar,
        securities: &SecurityReferences,
        latest: TradeDate,
    ) -> Result<(), StoreError> {
        for row in rows {
            securities.check(Self::NAME, row.security_id(), false)?;
            row.validate_date(calendar, latest)?;
        }
        Ok(())
    }
}

pub(crate) fn phase2_refs<T: Phase2Table>(
    rows: &[T],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    T::validate_refs(
        rows,
        calendar,
        &SecurityReferences::new(securities),
        calendar.last(),
    )
}

pub(crate) fn validate_update_flag(table: &str, value: i32) -> Result<(), StoreError> {
    if !matches!(value, 0 | 1) {
        return Err(StoreError::InvariantViolation(format!(
            "{table} update_flag must be 0 or 1"
        )));
    }
    Ok(())
}

macro_rules! announcement_table {
    ($row:ty, $stem:ident, $read:ident) => {
        impl crate::phase2::Phase2Table for $row {
            const NAME: &'static str = $stem;

            fn read(path: &std::path::Path) -> Result<Vec<Self>, crate::StoreError> {
                $read(path)
            }

            fn security_id(&self) -> qsuite_core::SecurityId {
                self.security_id
            }

            fn validate_date(
                &self,
                _: &qsuite_core::TradingCalendar,
                latest: qsuite_core::TradeDate,
            ) -> Result<(), crate::StoreError> {
                crate::dataset_codec::check_latest_date(
                    Self::NAME,
                    self.security_id,
                    "ann_date",
                    self.ann_date,
                    latest,
                )
            }
        }
    };
}

pub(crate) use announcement_table;
