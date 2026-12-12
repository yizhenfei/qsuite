use crate::{SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FundShare {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub fund_share: i64,
}
