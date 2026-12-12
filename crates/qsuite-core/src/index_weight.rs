use crate::{Decimal, SecurityId, TradeDate};

pub const PHASE2_WEIGHT_INDICES: &[&str] = &[
    "000016.SH",
    "000300.SH",
    "000905.SH",
    "000906.SH",
    "000852.SH",
    "399006.SZ",
    "000688.SH",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexWeight {
    pub index_id: SecurityId,
    pub trade_date: TradeDate,
    pub security_id: SecurityId,
    pub weight: Decimal,
}
