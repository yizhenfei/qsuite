//! Published ETF coverage. Only qdata reads bar partitions. Readers use manifest metadata.
use crate::{Manifest, StoreError, YearPartition};
use qsuite_core::{
    CorporateAction, DailyBar, FeeType, SecurityId, SecurityInfo, SecurityType, SettlementCycle,
    TradeDate, TradeStatus, TradingCalendar, etf_tick_size,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const SYMBOLS: [&str; 4] = ["511010.SH", "511260.SH", "511880.SH", "511990.SH"];

const PRICE_ONLY: &str = "511990.SH";
const RULE_START: &str = "2015-01-19";

pub fn request(params: &BTreeMap<String, String>) -> Result<Option<SecurityId>, &'static str> {
    let id = params.get("safe_haven_etf").map(String::as_str);
    let income = params.get("safe_haven_income").map(String::as_str);
    if id == Some(PRICE_ONLY) {
        if income != Some("price_only") {
            return Err("511990.SH requires safe_haven_income=price_only (daily income excluded)");
        }
    } else if income.is_some() {
        return Err("safe_haven_income only applies to 511990.SH");
    }
    id.map(|code| {
        if !SYMBOLS.contains(&code) {
            return Err("unsupported safe_haven_etf");
        }
        code.parse().map_err(|_| "invalid safe_haven_etf")
    })
    .transpose()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interval {
    pub security_id: String,
    pub category: String,
    pub start_date: String,
    pub end_date: String,
    pub tick_size: String,
    pub min_order_qty: i32,
    pub order_qty_step: i32,
    pub settlement_cycle: String,
    pub fee_type: String,
    pub income: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub security_id: String,
    pub status: String,
    pub missing_days: usize,
    pub action_count: Option<usize>,
    pub first_bar: Option<String>,
    pub last_bar: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub available: Vec<Interval>,
    pub diagnostics: Vec<Diagnostic>,
}

impl Catalog {
    pub fn covers(&self, id: SecurityId, first: TradeDate, last: TradeDate) -> bool {
        let code = id.to_string();
        let (a, b) = (first.to_string(), last.to_string());
        first <= last
            && self
                .available
                .iter()
                .any(|r| r.security_id == code && r.start_date <= a && r.end_date >= b)
    }
}

// Day-of-year bits are independent of calendar revisions. Only carry them forward
// for exactly the same immutable Parquet partition and symbol order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Year {
    sha256: String,
    valid: [[u64; 6]; SYMBOLS.len()],
}

fn bit(day: TradeDate) -> (usize, u64) {
    let jan = TradeDate::from_ymd(day.year(), 1, 1).expect("valid year");
    let n = (day.days_since_epoch() - jan.days_since_epoch()) as usize;
    (n / 64, 1u64 << (n % 64))
}

impl Year {
    fn from_rows(part: &YearPartition, rows: &[DailyBar]) -> Self {
        let mut valid = [[0; 6]; SYMBOLS.len()];
        for (i, code) in SYMBOLS.iter().enumerate() {
            let id: SecurityId = code.parse().expect("known ETF");
            let start = rows.partition_point(|r| r.security_id < id);
            for row in rows[start..].iter().take_while(|r| r.security_id == id) {
                if row.trade_status == TradeStatus::Suspended
                    || (row.volume > 0 && row.amount > qsuite_core::Decimal::ZERO)
                {
                    let (block, flag) = bit(row.trade_date);
                    valid[i][block] |= flag;
                }
            }
        }
        Self {
            sha256: part.sha256.clone(),
            valid,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    years: BTreeMap<i32, Year>,
    dependencies: [String; 3],
    catalog: Catalog,
}

fn dependencies(m: &Manifest) -> Option<[String; 3]> {
    let t = &m.tables;
    Some([
        t.trading_calendar.as_ref()?.sha256.clone(),
        t.security_info.as_ref()?.sha256.clone(),
        t.corporate_action.as_ref()?.sha256.clone(),
    ])
}

impl Coverage {
    pub(crate) fn build<'a>(
        manifest: &Manifest,
        calendar: &TradingCalendar,
        securities: &[SecurityInfo],
        actions: &[CorporateAction],
        parts: impl Iterator<Item = &'a YearPartition>,
        staged: &BTreeMap<i32, Vec<DailyBar>>,
        read: impl Fn(&YearPartition) -> Result<Vec<DailyBar>, StoreError>,
    ) -> Result<Self, StoreError> {
        let previous = manifest
            .tables
            .daily_bar
            .as_ref()
            .and_then(|b| b.safe_haven.as_ref());
        let mut years = BTreeMap::new();
        for p in parts {
            let year = if let Some(rows) = staged.get(&p.year) {
                Year::from_rows(p, rows)
            } else if let Some(y) = previous
                .and_then(|c| c.years.get(&p.year))
                .filter(|y| y.sha256 == p.sha256)
            {
                y.clone()
            } else {
                // First incremental publish from a legacy snapshot, one year at a time.
                Year::from_rows(p, &read(p)?)
            };
            years.insert(p.year, year);
        }
        let mut catalog = Catalog::default();
        for (i, &code) in SYMBOLS.iter().enumerate() {
            let id: SecurityId = code.parse()?;
            let money = matches!(code, "511880.SH" | "511990.SH");
            let expected = if money {
                FeeType::MoneyMarketEtf
            } else {
                FeeType::Etf
            };
            let mut diag = Diagnostic {
                security_id: code.into(),
                status: "missing_security".into(),
                missing_days: 0,
                first_bar: None,
                last_bar: None,
                action_count: Some(actions.iter().filter(|r| r.security_id == id).count()),
            };
            if let Some(sec) = securities.iter().find(|s| s.security_id == id) {
                let rules = sec.security_type == SecurityType::Etf
                    && sec.fee_type == Some(expected)
                    && sec.settlement_cycle == Some(SettlementCycle::TPlus0)
                    && sec.tick_size == Some(etf_tick_size())
                    && sec.min_order_qty == Some(100)
                    && sec.order_qty_step == Some(100);
                let mut continuous = false;
                let begin: TradeDate = RULE_START.parse()?;
                for &date in calendar
                    .dates()
                    .iter()
                    .filter(|&&d| d >= sec.list_date && sec.delist_date.is_none_or(|end| d < end))
                {
                    let (block, flag) = bit(date);
                    if !years
                        .get(&date.year())
                        .is_some_and(|y| y.valid[i][block] & flag != 0)
                    {
                        diag.missing_days += 1;
                        continuous = false;
                        continue;
                    }
                    diag.first_bar.get_or_insert_with(|| date.to_string());
                    diag.last_bar = Some(date.to_string());
                    if !rules || date < begin {
                        continue;
                    }
                    if continuous {
                        catalog
                            .available
                            .last_mut()
                            .expect("open interval")
                            .end_date = date.to_string();
                    } else {
                        catalog.available.push(Interval {
                            security_id: code.into(),
                            category: if money { "money" } else { "treasury" }.into(),
                            start_date: date.to_string(),
                            end_date: date.to_string(),
                            tick_size: "0.001".into(),
                            min_order_qty: 100,
                            order_qty_step: 100,
                            settlement_cycle: "T+0".into(),
                            fee_type: expected.to_string(),
                            income: if code == PRICE_ONLY {
                                "price_only"
                            } else {
                                "corporate_action"
                            }
                            .into(),
                        });
                        continuous = true;
                    }
                }
                diag.status = if !rules {
                    "rule_mismatch"
                } else if diag.missing_days > 0 {
                    "incomplete"
                } else if !catalog.available.iter().any(|r| r.security_id == code) {
                    "outside_window"
                } else {
                    "covered"
                }
                .into();
            }
            catalog.diagnostics.push(diag);
        }
        Ok(Self {
            years,
            catalog,
            dependencies: dependencies(manifest).ok_or_else(|| {
                StoreError::InvariantViolation("missing ETF coverage dependencies".into())
            })?,
        })
    }
}

impl Manifest {
    pub fn safe_haven_catalog(&self) -> Catalog {
        if let Some(bars) = &self.tables.daily_bar
            && let Some(summary) = &bars.safe_haven
            && dependencies(self).as_ref() == Some(&summary.dependencies)
            && summary.years.len() == bars.partitions.len()
            && bars.partitions.iter().all(|p| {
                summary
                    .years
                    .get(&p.year)
                    .is_some_and(|y| y.sha256 == p.sha256)
            })
        {
            return summary.catalog.clone();
        }
        Catalog {
            available: Vec::new(),
            diagnostics: SYMBOLS
                .into_iter()
                .map(|code| Diagnostic {
                    security_id: code.into(),
                    status: "unverified".into(),
                    missing_days: 0,
                    first_bar: None,
                    last_bar: None,
                    action_count: None,
                })
                .collect(),
        }
    }
}
