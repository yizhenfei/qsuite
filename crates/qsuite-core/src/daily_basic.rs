use crate::{Decimal, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DailyBasic {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub turnover_rate: Option<Decimal>,
    pub turnover_rate_f: Option<Decimal>,
    pub pe: Option<Decimal>,
    pub pe_ttm: Option<Decimal>,
    pub pb: Option<Decimal>,
    pub ps: Option<Decimal>,
    pub ps_ttm: Option<Decimal>,
    pub dv_ratio: Option<Decimal>,
    pub dv_ttm: Option<Decimal>,
    pub free_share: Option<i64>,
}
