use crate::{CoreError, Decimal, PRICE_SCALE, SecurityId, TradeDate, to_scaled_i64};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexDailyBar {
    pub index_id: SecurityId,
    pub trade_date: TradeDate,
    pub pre_close: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Decimal,
}

impl IndexDailyBar {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        index_id: SecurityId,
        trade_date: TradeDate,
        pre_close: Decimal,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        volume: i64,
        amount: Decimal,
    ) -> Result<Self, CoreError> {
        let bar = Self {
            index_id,
            trade_date,
            pre_close,
            open,
            high,
            low,
            close,
            volume,
            amount,
        };
        bar.validate()?;
        Ok(bar)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        use CoreError::InvalidIndexDailyBar as Invalid;
        for price in [self.pre_close, self.open, self.high, self.low, self.close] {
            if price <= Decimal::ZERO {
                return Err(Invalid(format!("non-positive price {price}")));
            }
            to_scaled_i64(price, PRICE_SCALE)?;
        }
        let range = self.low..=self.high;
        if !range.contains(&self.open) || !range.contains(&self.close) {
            return Err(Invalid("open or close outside low/high range".into()));
        }
        if self.volume < 0 || self.amount < Decimal::ZERO {
            return Err(Invalid("negative volume or amount".into()));
        }
        to_scaled_i64(self.amount, PRICE_SCALE)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexConstituent {
    pub index_id: SecurityId,
    pub security_id: SecurityId,
    pub in_date: TradeDate,
    pub out_date: Option<TradeDate>,
}

impl IndexConstituent {
    pub fn new(
        index_id: SecurityId,
        security_id: SecurityId,
        in_date: TradeDate,
        out_date: Option<TradeDate>,
    ) -> Result<Self, CoreError> {
        let member = Self {
            index_id,
            security_id,
            in_date,
            out_date,
        };
        member.validate()?;
        Ok(member)
    }
    pub fn validate(&self) -> Result<(), CoreError> {
        use CoreError::InvalidIndexConstituent as Invalid;
        if self.index_id == self.security_id {
            return Err(Invalid("index cannot be its own constituent".into()));
        }
        if self.out_date.is_some_and(|out| out <= self.in_date) {
            return Err(Invalid("out_date must follow in_date".into()));
        }
        Ok(())
    }
    pub fn is_active_on(&self, date: TradeDate) -> bool {
        self.in_date <= date && self.out_date.is_none_or(|out| date < out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CALENDAR_START_DATE as START;

    #[test]
    fn daily_bar_bounds() {
        let one = Decimal::ONE;
        let bar = IndexDailyBar::new(
            "000300.SH".parse().unwrap(),
            START,
            one,
            one,
            one,
            one,
            one,
            0,
            Decimal::ZERO,
        )
        .unwrap();
        for invalid in [
            IndexDailyBar {
                pre_close: Decimal::ZERO,
                ..bar
            },
            IndexDailyBar { high: -one, ..bar },
            IndexDailyBar {
                low: Decimal::new(1, 5),
                ..bar
            },
            IndexDailyBar {
                open: one + one,
                ..bar
            },
            IndexDailyBar {
                close: Decimal::new(5, 1),
                ..bar
            },
            IndexDailyBar { volume: -1, ..bar },
            IndexDailyBar {
                amount: -one,
                ..bar
            },
            IndexDailyBar {
                amount: Decimal::new(1, 5),
                ..bar
            },
            IndexDailyBar {
                amount: Decimal::MAX,
                ..bar
            },
        ] {
            assert!(invalid.validate().is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn membership_boundaries() {
        let index = "000300.SH".parse().unwrap();
        let stock = "600000.SH".parse().unwrap();
        let end = START.next_day().unwrap();
        assert!(IndexConstituent::new(index, index, START, None).is_err());
        for out in [START, START.prev_day().unwrap()] {
            assert!(IndexConstituent::new(index, stock, START, Some(out)).is_err());
        }
        let member = IndexConstituent::new(index, stock, START, Some(end)).unwrap();
        assert!(!member.is_active_on(START.prev_day().unwrap()));
        assert!(member.is_active_on(START));
        assert!(!member.is_active_on(end));
        assert!(
            IndexConstituent::new(index, stock, START, None)
                .unwrap()
                .is_active_on(end)
        );
    }
}
