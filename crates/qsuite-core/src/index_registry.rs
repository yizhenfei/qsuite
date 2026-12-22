use crate::{SecurityId, TradeDate};

pub const CSI300_INDEX_ID: &str = "000300.SH";
pub const CSI300_INDEX_NAME: &str = "沪深300";
pub const CSI300_LIST_DATE_STR: &str = "2005-04-08";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexDailySource {
    CsIndex,
    CsIndexOnly,
    EastMoney,
    Tushare,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexConstituentSource {
    BaoStockCsIndexSina,
    Union,
    MonthlyWeight,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BroadIndexSpec {
    pub id: &'static str,
    pub name: &'static str,
    pub list_date: &'static str,
    pub sample_size: usize,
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

use IndexConstituentSource::BaoStockCsIndexSina;
use IndexDailySource::CsIndex;

pub const BROAD_INDICES: &[BroadIndexSpec] = &[
    BroadIndexSpec {
        id: "000016.SH",
        name: "上证50",
        sample_size: 50,
        list_date: "2004-01-02",
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: CSI300_INDEX_ID,
        name: CSI300_INDEX_NAME,
        sample_size: 300,
        list_date: CSI300_LIST_DATE_STR,
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: "000905.SH",
        name: "中证500",
        sample_size: 500,
        list_date: "2007-01-15",
        daily_source: CsIndex,
        constituent_source: BaoStockCsIndexSina,
    },
    BroadIndexSpec {
        id: "000906.SH",
        name: "中证800",
        sample_size: 800,
        list_date: "2007-01-15",
        daily_source: CsIndex,
        constituent_source: IndexConstituentSource::Union,
    },
    BroadIndexSpec {
        id: "000852.SH",
        name: "中证1000",
        sample_size: 1000,
        list_date: "2014-10-17",
        daily_source: CsIndex,
        constituent_source: IndexConstituentSource::MonthlyWeight,
    },
    BroadIndexSpec {
        id: "399006.SZ",
        name: "创业板指",
        sample_size: 100,
        list_date: "2010-06-01",
        daily_source: IndexDailySource::Tushare,
        constituent_source: IndexConstituentSource::MonthlyWeight,
    },
    BroadIndexSpec {
        id: "000688.SH",
        name: "科创50",
        sample_size: 50,
        list_date: "2020-07-23",
        daily_source: IndexDailySource::Tushare,
        constituent_source: IndexConstituentSource::MonthlyWeight,
    },
    BroadIndexSpec {
        id: "H00300.CSI",
        name: "沪深300（全收益）",
        sample_size: 300,
        list_date: "2005-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "H00905.CSI",
        name: "中证500（全收益）",
        sample_size: 500,
        list_date: "2005-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "H00852.CSI",
        name: "中证1000（全收益）",
        sample_size: 1000,
        list_date: "2005-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "H00922.CSI",
        name: "中证红利（全收益）",
        sample_size: 100,
        list_date: "2005-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "000922.CSI",
        name: "中证红利（价格）",
        sample_size: 100,
        list_date: "2005-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "H20269.CSI",
        name: "中证红利低波（全收益）",
        sample_size: 50,
        list_date: "2006-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
    BroadIndexSpec {
        id: "H30269.CSI",
        name: "中证红利低波（价格）",
        sample_size: 50,
        list_date: "2006-01-04",
        daily_source: IndexDailySource::CsIndexOnly,
        constituent_source: IndexConstituentSource::None,
    },
];

pub fn broad_index_spec(id: SecurityId) -> Option<&'static BroadIndexSpec> {
    BROAD_INDICES.iter().find(|spec| spec.security_id() == id)
}

pub fn has_index_constituent_sources(id: SecurityId) -> bool {
    broad_index_spec(id).is_some_and(BroadIndexSpec::constituent_enabled)
}
