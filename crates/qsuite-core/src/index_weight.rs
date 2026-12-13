use crate::{Decimal, SecurityId, TradeDate, index_registry::BROAD_INDICES};

pub const PHASE2_WEIGHT_INDICES: &[&str] = &{
    let mut ids = [""; BROAD_INDICES.len()];
    let mut i = 0;
    while i < ids.len() {
        ids[i] = BROAD_INDICES[i].id;
        i += 1;
    }
    ids
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexWeight {
    pub index_id: SecurityId,
    pub trade_date: TradeDate,
    pub security_id: SecurityId,
    pub weight: Decimal,
}
