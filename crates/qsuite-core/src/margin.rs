use crate::{Decimal, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarginTrading {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub margin_balance: Decimal,
    pub margin_buy: Decimal,
    pub margin_repay: Option<Decimal>,
    pub short_balance: Option<Decimal>,
    pub short_volume: i64,
    pub short_sell_volume: i64,
    pub short_repay_volume: Option<i64>,
}
