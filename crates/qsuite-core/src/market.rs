use crate::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorporateAction {
    pub security_id: SecurityId,
    pub ex_date: TradeDate,
    pub cash_dividend_per_unit: Decimal,
    pub share_multiplier: Decimal,
    pub cum_adj_factor: Decimal,
}

fn fits(value: Decimal, scale: u32) -> bool {
    value.scale() <= scale && to_scaled_i64(value, scale).is_ok()
}

impl CorporateAction {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.ex_date < CALENDAR_START_DATE
            || !fits(self.cash_dividend_per_unit, DIVIDEND_SCALE)
            || !fits(self.share_multiplier, DIVIDEND_SCALE)
            || !fits(self.cum_adj_factor, ADJ_FACTOR_SCALE)
            || self.cash_dividend_per_unit < Decimal::ZERO
            || self.share_multiplier <= Decimal::ZERO
            || self.cum_adj_factor <= Decimal::ZERO
            || (self.cash_dividend_per_unit.is_zero() && self.share_multiplier == Decimal::ONE)
        {
            return Err(CoreError::InvalidCorporateAction(format!("{self:?}")));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyBar {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub pre_close: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Decimal,
    pub trade_status: TradeStatus,
    pub risk_status: RiskStatus,
    pub has_price_limit: bool,
    pub limit_up: Decimal,
    pub limit_down: Decimal,
}
impl DailyBar {
    pub fn validate(&self) -> Result<(), CoreError> {
        let prices = [self.open, self.high, self.low, self.close];
        let limits_valid = if self.has_price_limit {
            self.limit_down > Decimal::ZERO && self.limit_up >= self.limit_down
        } else {
            self.limit_up.is_zero() && self.limit_down.is_zero()
        };
        let valid = match self.trade_status {
            TradeStatus::Trading => {
                self.low > Decimal::ZERO
                    && [self.open, self.close]
                        .into_iter()
                        .all(|v| self.low <= v && v <= self.high)
                    && (!self.has_price_limit
                        || (self.low >= self.limit_down && self.high <= self.limit_up))
            }
            TradeStatus::Suspended => {
                self.volume == 0
                    && self.amount.is_zero()
                    && prices.iter().all(|&v| v == self.pre_close)
            }
        };
        if self.trade_date < CALENDAR_START_DATE
            || self.volume < 0
            || self.amount < Decimal::ZERO
            || self.pre_close <= Decimal::ZERO
            || !limits_valid
            || !valid
            || !prices
                .into_iter()
                .chain([self.amount, self.pre_close, self.limit_up, self.limit_down])
                .all(|v| fits(v, PRICE_SCALE))
        {
            return Err(CoreError::InvalidDailyBar(format!("{self:?}")));
        }
        Ok(())
    }
}
