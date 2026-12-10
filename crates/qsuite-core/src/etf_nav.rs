use crate::{
    CALENDAR_START_DATE, CoreError, Decimal, PRICE_SCALE, SecurityId, TradeDate, to_scaled_i64,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EtfNav {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub unit_nav: Decimal,
    pub acc_nav: Decimal,
}

impl EtfNav {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.trade_date < CALENDAR_START_DATE {
            return Err(CoreError::InvalidEtfNav(format!(
                "trade_date must be on or after {CALENDAR_START_DATE}"
            )));
        }
        for (name, value) in [("unit_nav", self.unit_nav), ("acc_nav", self.acc_nav)] {
            if value <= Decimal::ZERO {
                return Err(CoreError::InvalidEtfNav(format!("{name} must be positive")));
            }
            to_scaled_i64(value, PRICE_SCALE)
                .map_err(|err| CoreError::InvalidEtfNav(format!("{name}: {err}")))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_both_positive_decimal_fields_and_calendar_start() {
        let mut row = EtfNav {
            security_id: "510300.SH".parse().unwrap(),
            trade_date: CALENDAR_START_DATE,
            unit_nav: "99999999999999.9999".parse().unwrap(),
            acc_nav: "0.0001".parse().unwrap(),
        };
        assert!(row.validate().is_ok());
        for invalid in ["0", "-1", "1.00001", "100000000000000"] {
            let invalid = invalid.parse().unwrap();
            for (unit_nav, acc_nav) in [(invalid, row.acc_nav), (row.unit_nav, invalid)] {
                let bad = EtfNav {
                    unit_nav,
                    acc_nav,
                    ..row.clone()
                };
                assert!(matches!(bad.validate(), Err(CoreError::InvalidEtfNav(_))));
            }
        }
        row.trade_date = CALENDAR_START_DATE.prev_day().unwrap();
        assert!(matches!(row.validate(), Err(CoreError::InvalidEtfNav(_))));
    }
}
