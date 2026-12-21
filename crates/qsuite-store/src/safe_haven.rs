//! Published ETF coverage. Only qdata reads bar partitions. Readers use manifest metadata.
use crate::{Manifest, StoreError, YearPartition};
use qsuite_core::{
    CorporateAction, DailyBar, FeeType, SecurityId, SecurityInfo, SecurityType, SettlementCycle,
    TradeDate, TradeStatus, TradingCalendar, etf_tick_size,
};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

pub const SYMBOLS: [&str; 5] = [
    "511010.SH",
    "511260.SH",
    "511880.SH",
    "511990.SH",
    "518880.SH",
];

const PRICE_ONLY: &str = "511990.SH";
const PRICE_ONLY_INCOME: &str = "price_only";

struct Spec {
    category: &'static str,
    rule_start: &'static str,
    fee_type: FeeType,
    income: &'static str,
}

fn spec(code: &str) -> Spec {
    match code {
        "511010.SH" | "511260.SH" => Spec {
            category: "treasury",
            rule_start: "2015-01-19",
            fee_type: FeeType::Etf,
            income: "corporate_action",
        },
        "511880.SH" => Spec {
            category: "money",
            rule_start: "2015-01-19",
            fee_type: FeeType::MoneyMarketEtf,
            income: "corporate_action",
        },
        "511990.SH" => Spec {
            category: "money",
            rule_start: "2015-01-19",
            fee_type: FeeType::MoneyMarketEtf,
            income: PRICE_ONLY_INCOME,
        },
        "518880.SH" => Spec {
            category: "gold",
            rule_start: "2013-07-29",
            fee_type: FeeType::Etf,
            income: "corporate_action",
        },
        _ => panic!("unknown safe-haven ETF: {code}"),
    }
}

pub fn request(params: &BTreeMap<String, String>) -> Result<Vec<SecurityId>, &'static str> {
    let raw = params.get("safe_haven_etf").map(String::as_str);
    let income = params.get("safe_haven_income").map(String::as_str);
    let mut ids = Vec::new();
    let mut has_price_only = false;
    if let Some(raw) = raw {
        if raw.trim().is_empty() {
            return Err("safe_haven_etf cannot be empty");
        }
        for part in raw.split(',') {
            let code = part.trim();
            if code.is_empty() {
                return Err("safe_haven_etf contains empty item");
            }
            if !SYMBOLS.contains(&code) {
                return Err("unsupported safe_haven_etf");
            }
            let id: SecurityId = code.parse().map_err(|_| "invalid safe_haven_etf")?;
            if ids.contains(&id) {
                return Err("duplicate safe_haven_etf");
            }
            if code == PRICE_ONLY {
                has_price_only = true;
            }
            ids.push(id);
        }
    }
    if has_price_only {
        if income != Some(PRICE_ONLY_INCOME) {
            return Err("511990.SH requires safe_haven_income=price_only (daily income excluded)");
        }
    } else if income.is_some() {
        return Err("safe_haven_income only applies to 511990.SH");
    }
    Ok(ids)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowCoverage {
    /// Entire requested backtest window is covered continuously.
    Full { active_from: TradeDate },
    /// Lifecycle coverage verified, but listing/rule start falls inside the window.
    PartialPreListing {
        active_from: TradeDate,
        degraded_days: usize,
    },
    /// Lifecycle coverage verified, but listing/rule start is after the window end.
    AllPreListing {
        active_from: TradeDate,
        degraded_days: usize,
    },
}

impl WindowCoverage {
    pub fn active_from(&self) -> TradeDate {
        match *self {
            Self::Full { active_from }
            | Self::PartialPreListing { active_from, .. }
            | Self::AllPreListing { active_from, .. } => active_from,
        }
    }

    pub fn notice(&self, id: SecurityId) -> Option<String> {
        match *self {
            Self::Full { .. } => None,
            Self::PartialPreListing {
                active_from,
                degraded_days,
            } => Some(format!(
                "{id} active from {active_from}; prior {degraded_days} trading days degraded"
            )),
            Self::AllPreListing {
                active_from,
                degraded_days,
            } => Some(format!(
                "{id} available from {active_from}; all {degraded_days} trading days degraded"
            )),
        }
    }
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

    pub fn resolve_window(
        &self,
        id: SecurityId,
        trading_days: &[TradeDate],
    ) -> Option<WindowCoverage> {
        let (&w_start, &w_end) = (trading_days.first()?, trading_days.last()?);
        let code = id.to_string();
        if !self
            .diagnostics
            .iter()
            .any(|d| d.security_id == code && d.status == "covered")
        {
            return None;
        }
        let mut intervals = self.available.iter().filter(|r| r.security_id == code);
        let interval = intervals.next()?;
        if intervals.next().is_some() {
            // Multiple intervals indicate an internal coverage gap.
            return None;
        }
        let start: TradeDate = interval.start_date.parse().ok()?;
        let end: TradeDate = interval.end_date.parse().ok()?;
        if end < w_end {
            return None;
        }
        if start <= w_start {
            Some(WindowCoverage::Full {
                active_from: w_start,
            })
        } else if start <= w_end {
            let degraded_days = trading_days.partition_point(|&d| d < start);
            Some(WindowCoverage::PartialPreListing {
                active_from: start,
                degraded_days,
            })
        } else {
            Some(WindowCoverage::AllPreListing {
                active_from: start,
                degraded_days: trading_days.len(),
            })
        }
    }
}

// Day-of-year bits are independent of calendar revisions. Keyed by security code
// so expanding SYMBOLS never breaks historical manifests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Year {
    sha256: String,
    valid: BTreeMap<String, [u64; 6]>,
}

fn bit(day: TradeDate) -> (usize, u64) {
    let jan = TradeDate::from_ymd(day.year(), 1, 1).expect("valid year");
    let n = (day.days_since_epoch() - jan.days_since_epoch()) as usize;
    (n / 64, 1u64 << (n % 64))
}

impl Year {
    fn from_rows(part: &YearPartition, rows: &[DailyBar]) -> Self {
        let mut valid = BTreeMap::new();
        for &code in &SYMBOLS {
            let id: SecurityId = code.parse().expect("known ETF");
            let mut bits = [0u64; 6];
            let start = rows.partition_point(|r| r.security_id < id);
            for row in rows[start..].iter().take_while(|r| r.security_id == id) {
                if row.trade_status == TradeStatus::Suspended
                    || (row.volume > 0 && row.amount > qsuite_core::Decimal::ZERO)
                {
                    let (block, flag) = bit(row.trade_date);
                    bits[block] |= flag;
                }
            }
            valid.insert(code.to_owned(), bits);
        }
        Self {
            sha256: part.sha256.clone(),
            valid,
        }
    }

    fn has_all_symbols(&self) -> bool {
        SYMBOLS.iter().all(|&code| self.valid.contains_key(code))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    years: BTreeMap<i32, Year>,
    dependencies: [String; 3],
    catalog: Catalog,
}

fn is_legacy_year_array(value: &serde_json::Value) -> bool {
    value
        .get("years")
        .and_then(|y| y.as_object())
        .is_some_and(|years| {
            years
                .values()
                .any(|entry| entry.get("valid").is_some_and(serde_json::Value::is_array))
        })
}

pub(crate) fn deserialize_opt<'de, D>(deserializer: D) -> Result<Option<Coverage>, D::Error>
where
    D: Deserializer<'de>,
{
    let value: Option<serde_json::Value> = Option::deserialize(deserializer)?;
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() || is_legacy_year_array(&value) {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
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
                .filter(|y| y.sha256 == p.sha256 && y.has_all_symbols())
            {
                y.clone()
            } else {
                // First incremental publish from a legacy snapshot or expanded symbol set.
                Year::from_rows(p, &read(p)?)
            };
            years.insert(p.year, year);
        }
        let mut catalog = Catalog::default();
        for &code in &SYMBOLS {
            let id: SecurityId = code.parse()?;
            let info = spec(code);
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
                    && sec.fee_type == Some(info.fee_type)
                    && sec.settlement_cycle == Some(SettlementCycle::TPlus0)
                    && sec.tick_size == Some(etf_tick_size())
                    && sec.min_order_qty == Some(100)
                    && sec.order_qty_step == Some(100);
                let mut continuous = false;
                let begin: TradeDate = info.rule_start.parse()?;
                for &date in calendar
                    .dates()
                    .iter()
                    .filter(|&&d| d >= sec.list_date && sec.delist_date.is_none_or(|end| d < end))
                {
                    let (block, flag) = bit(date);
                    if !years
                        .get(&date.year())
                        .and_then(|y| y.valid.get(code))
                        .is_some_and(|bits| bits[block] & flag != 0)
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
                            category: info.category.into(),
                            start_date: date.to_string(),
                            end_date: date.to_string(),
                            tick_size: "0.001".into(),
                            min_order_qty: 100,
                            order_qty_step: 100,
                            settlement_cycle: "T+0".into(),
                            fee_type: info.fee_type.to_string(),
                            income: info.income.into(),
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
            && summary.catalog.diagnostics.len() == SYMBOLS.len()
            && SYMBOLS.iter().all(|&code| {
                summary
                    .catalog
                    .diagnostics
                    .iter()
                    .any(|d| d.security_id == code)
            })
            && bars.partitions.iter().all(|p| {
                summary
                    .years
                    .get(&p.year)
                    .is_some_and(|y| y.sha256 == p.sha256 && y.has_all_symbols())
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
