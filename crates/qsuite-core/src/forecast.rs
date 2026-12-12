use crate::{Decimal, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Forecast {
    pub security_id: SecurityId,
    pub end_date: TradeDate,
    pub ann_date: TradeDate,
    pub first_ann_date: Option<TradeDate>,
    pub forecast_type: String,
    pub p_change_min: Option<Decimal>,
    pub p_change_max: Option<Decimal>,
    pub net_profit_min: Option<Decimal>,
    pub net_profit_max: Option<Decimal>,
    pub last_parent_net: Option<Decimal>,
    pub update_flag: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Express {
    pub security_id: SecurityId,
    pub end_date: TradeDate,
    pub ann_date: TradeDate,
    pub revenue: Option<Decimal>,
    pub operate_profit: Option<Decimal>,
    pub total_profit: Option<Decimal>,
    pub n_income: Option<Decimal>,
    pub total_assets: Option<Decimal>,
    pub equity_attr_p: Option<Decimal>,
    pub diluted_eps: Option<Decimal>,
    pub bps: Option<Decimal>,
    pub diluted_roe: Option<Decimal>,
    pub update_flag: i32,
}
