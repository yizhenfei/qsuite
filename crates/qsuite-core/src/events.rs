use crate::{Decimal, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareFloat {
    pub security_id: SecurityId,
    pub float_date: TradeDate,
    pub ann_date: TradeDate,
    pub float_share: i64,
    pub float_ratio: Option<Decimal>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HolderTrade {
    pub security_id: SecurityId,
    pub ann_date: TradeDate,
    pub in_de: String,
    pub holder_type: String,
    pub change_vol: i64,
    pub change_ratio: Option<Decimal>,
    pub avg_price: Option<Decimal>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Repurchase {
    pub security_id: SecurityId,
    pub ann_date: TradeDate,
    pub end_date: Option<TradeDate>,
    pub proc: String,
    pub vol: Option<i64>,
    pub amount: Option<Decimal>,
    pub high_limit: Option<Decimal>,
    pub low_limit: Option<Decimal>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PledgeStat {
    pub security_id: SecurityId,
    pub end_date: TradeDate,
    pub pledge_count: i32,
    pub unrest_pledge: i64,
    pub rest_pledge: i64,
    pub total_share: i64,
    pub pledge_ratio: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HolderNumber {
    pub security_id: SecurityId,
    pub end_date: TradeDate,
    pub ann_date: TradeDate,
    pub holder_num: i64,
}
