use crate::{Decimal, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyFlow {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub buy_sm_vol: i64,
    pub sell_sm_vol: i64,
    pub buy_md_vol: i64,
    pub sell_md_vol: i64,
    pub buy_lg_vol: i64,
    pub sell_lg_vol: i64,
    pub buy_elg_vol: i64,
    pub sell_elg_vol: i64,
    pub buy_sm_amount: Decimal,
    pub sell_sm_amount: Decimal,
    pub buy_md_amount: Decimal,
    pub sell_md_amount: Decimal,
    pub buy_lg_amount: Decimal,
    pub sell_lg_amount: Decimal,
    pub buy_elg_amount: Decimal,
    pub sell_elg_amount: Decimal,
    pub net_mf_vol: i64,
    pub net_mf_amount: Decimal,
}
