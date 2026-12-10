use crate::{CSI300_INDEX_ID, CSI300_INDEX_NAME, CSI300_LIST_DATE_STR};
use qsuite_core::{SecurityId, TradeDate};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexDailySource {
    CsIndex,
    EastMoney,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexConstituentSource {
    BaoStockCsIndexSina,
    CnIndexOfficial,
    CsIndexNoticePending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BroadIndexSpec {
    pub id: &'static str,
    pub name: &'static str,
    pub list_date: &'static str,
    pub daily_source: IndexDailySource,
    pub constituent_source: IndexConstituentSource,
}

impl BroadIndexSpec {
    pub fn security_id(&self) -> SecurityId {
        self.id.parse().expect("valid broad index ID")
    }

    pub fn list_trade_date(&self) -> TradeDate {
        self.list_date
            .parse()
            .expect("valid broad index listing date")
    }

    pub fn constituent_enabled(&self) -> bool {
        matches!(self.constituent_source, BaoStockCsIndexSina)
    }
}

use IndexConstituentSource::{BaoStockCsIndexSina, CnIndexOfficial, CsIndexNoticePending};
use IndexDailySource::{CsIndex, EastMoney};

pub const BROAD_INDICES: &[BroadIndexSpec] = &[
    BroadIndexSpec {
        id: "000016.SH",
        name: "上证50",
        list_date: "2004-01-02",
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: CSI300_INDEX_ID,
        name: CSI300_INDEX_NAME,
        list_date: CSI300_LIST_DATE_STR,
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: "000510.SH",
        name: "中证A500",
        list_date: "2024-09-23",
        daily_source: CsIndex,
        constituent_source: CsIndexNoticePending,
    },
    BroadIndexSpec {
        id: "000688.SH",
        name: "科创50",
        list_date: "2020-07-23",
        daily_source: CsIndex,
        constituent_source: CsIndexNoticePending,
    },
    BroadIndexSpec {
        id: "000852.SH",
        name: "中证1000",
        list_date: "2014-10-17",
        daily_source: CsIndex,
        constituent_source: CsIndexNoticePending,
    },
    BroadIndexSpec {
        id: "000905.SH",
        name: "中证500",
        list_date: "2007-01-15",
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: "399006.SZ",
        name: "创业板指",
        list_date: "2010-06-01",
        daily_source: EastMoney,
        constituent_source: CnIndexOfficial,
    },
];

pub fn broad_index_spec(id: SecurityId) -> Option<&'static BroadIndexSpec> {
    BROAD_INDICES.iter().find(|spec| spec.security_id() == id)
}
