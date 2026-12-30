//! Streaming PIT estimator. The two-day queue delays *settlement* only.
//! No future price is available to the descriptor and standardization code.
#![expect(
    clippy::float_arithmetic,
    reason = "Dimensionless returns, regression inputs and statistical diagnostics"
)]

use crate::{descriptors::History, regression, standardize};
use qsuite_core::{
    CorporateAction, DailyBar, DailyBasic, Decimal, FinancialReport, RiskStatus, SecurityId,
    SecurityIndustry, SecurityInfo, SecurityType, ShareCapital, TradeDate, TradeStatus,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind},
    pit_industry_on, sw_l1_sector_code,
};
use rust_decimal::prelude::ToPrimitive;
use std::collections::{BTreeMap, HashMap, VecDeque};

/// Shared source tables, sorted/indexed once by the estimator.
pub struct Events {
    pub securities: Vec<SecurityInfo>,
    pub industries: Vec<SecurityIndustry>,
    pub shares: Vec<ShareCapital>,
    pub actions: Vec<CorporateAction>,
    pub reports: Vec<FinancialReport>,
}

struct Stock {
    listed: TradeDate,
    delisted: Option<TradeDate>,
    shares: Vec<ShareCapital>,
    actions: Vec<CorporateAction>,
    industries: Vec<SecurityIndustry>,
    reports: Vec<FinancialReport>,
    next_report: usize,
    last_close: Option<(TradeDate, Decimal)>,
    history: History,
}

#[derive(Clone, Copy)]
struct Quote {
    close: Decimal,
    open: Decimal,
    trading: bool,
    buyable: bool,
}

/// One settled cross section in canonical security order.
pub struct Day {
    pub date: TradeDate,
    pub rows: Vec<Cne5ExposureRow>,
    pub returns: Vec<Cne5FactorReturnRow>,
    pub skipped: Vec<(Cne5ReturnKind, &'static str)>,
    pub clipped: usize,
    pub max_quantization_error: f64,
}

struct Frame {
    day: Day,
    circ_caps: Vec<f64>,
    quotes: HashMap<SecurityId, Quote>,
}

pub struct Builder {
    stocks: BTreeMap<SecurityId, Stock>,
    start: TradeDate,
    previous: Option<TradeDate>,
    pending: VecDeque<Frame>,
}

fn ratio(end: Decimal, start: Decimal) -> Option<f64> {
    end.checked_div(start)?.checked_sub(Decimal::ONE)?.to_f64()
}

impl Builder {
    pub fn new(start: TradeDate, events: Events) -> Self {
        let mut stocks = events
            .securities
            .into_iter()
            .filter(|s| s.security_type == SecurityType::Stock)
            .map(|s| {
                (
                    s.security_id,
                    Stock {
                        listed: s.list_date,
                        delisted: s.delist_date,
                        shares: Vec::new(),
                        actions: Vec::new(),
                        industries: Vec::new(),
                        reports: Vec::new(),
                        next_report: 0,
                        last_close: None,
                        history: History::default(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        for row in events.industries {
            if let Some(s) = stocks.get_mut(&row.security_id) {
                s.industries.push(row);
            }
        }
        for row in events.shares {
            if let Some(s) = stocks.get_mut(&row.security_id) {
                s.shares.push(row);
            }
        }
        for row in events.actions {
            if let Some(s) = stocks.get_mut(&row.security_id) {
                s.actions.push(row);
            }
        }
        for row in events.reports {
            if let Some(s) = stocks.get_mut(&row.security_id) {
                s.reports.push(row);
            }
        }
        for stock in stocks.values_mut() {
            stock
                .reports
                .sort_unstable_by_key(|r| (r.ann_date, r.end_date, r.update_flag));
        }
        Self {
            stocks,
            start,
            previous: None,
            pending: VecDeque::new(),
        }
    }

    /// Call once per session in ascending order, including pre-roll sessions.
    /// Both input slices are sorted by security ID.
    pub fn observe(
        &mut self,
        date: TradeDate,
        bars: &[DailyBar],
        basic: &[DailyBasic],
    ) -> Result<Option<Day>, String> {
        if self.previous.is_some_and(|d| d >= date) {
            return Err("CNE5 trading dates out of order".to_owned());
        }
        let mut quotes = HashMap::with_capacity(bars.len());
        let mut rows = Vec::with_capacity(bars.len());
        let mut circ_caps = Vec::with_capacity(bars.len());
        let mut observations = Vec::with_capacity(bars.len());
        let mut weighted_ret = 0.;
        let mut weight = 0.;
        let mut basics = basic.iter().peekable();
        for bar in bars {
            let id = bar.security_id;
            let Some(stock) = self.stocks.get_mut(&id) else {
                continue;
            };
            if date < stock.listed || stock.delisted.is_some_and(|d| date >= d) {
                continue;
            }
            let adj = stock.actions[..stock.actions.partition_point(|a| a.ex_date <= date)]
                .last()
                .map_or(Decimal::ONE, |a| a.cum_adj_factor);
            let adjust = |value: Decimal| {
                value
                    .checked_mul(adj)
                    .ok_or_else(|| format!("CNE5 adjustment overflow {id} {date}"))
            };
            let close = adjust(bar.close)?;
            let trading = bar.trade_status == TradeStatus::Trading && bar.volume > 0;
            let ret = stock
                .last_close
                .filter(|(d, _)| Some(*d) == self.previous && trading)
                .and_then(|(_, last)| ratio(close, last));
            stock.last_close = Some((date, close));
            quotes.insert(
                id,
                Quote {
                    close,
                    open: adjust(bar.open)?,
                    trading,
                    buyable: trading && (!bar.has_price_limit || bar.open < bar.limit_up),
                },
            );

            let shares =
                stock.shares[..stock.shares.partition_point(|s| s.change_date <= date)].last();
            let market_cap = |qty: i64| {
                bar.close
                    .checked_mul(qty.into())
                    .ok_or_else(|| format!("CNE5 market cap overflow {id} {date}"))
            };
            let cap = shares.map(|s| market_cap(s.total_shares)).transpose()?;
            let circ = shares
                .map(|s| market_cap(s.circulating_shares))
                .transpose()?
                .and_then(|x| x.to_f64())
                .unwrap_or_default();
            let sector = pit_industry_on(&stock.industries, date)
                .and_then(|r| sw_l1_sector_code(&r.sector))
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let eligible = trading
                && bar.risk_status == RiskStatus::Normal
                && date.days_since_epoch() - stock.listed.days_since_epoch() >= 60
                && sector != 0
                && circ > 0.
                && cap.is_some_and(|x| x > Decimal::ZERO);
            if eligible && let Some(r) = ret {
                weighted_ret += circ * r;
                weight += circ;
            }
            rows.push(Cne5ExposureRow {
                security_id: id,
                trade_date: date,
                styles: [0.; 10],
                sector_code: sector,
                in_est_universe: eligible,
                est_weight: 0.,
                specific_ret_c2c: None,
                specific_ret_o2o: None,
            });
            circ_caps.push(circ);
            while basics.peek().is_some_and(|b| b.security_id < id) {
                basics.next();
            }
            let b = basics.peek().filter(|b| b.security_id == id && trading);
            observations.push((
                ret,
                cap,
                b.and_then(|b| b.pb),
                b.and_then(|b| b.turnover_rate),
                bar.trade_status == TradeStatus::Suspended,
            ));
        }
        self.previous = Some(date);
        let market = if weight > 0. {
            Some(weighted_ret / weight)
        } else {
            None
        };
        let mut raw = Vec::with_capacity(rows.len());
        for (row, (ret, cap, pb, turnover, suspended)) in rows.iter().zip(observations) {
            let stock = self
                .stocks
                .get_mut(&row.security_id)
                .expect("stock was indexed");
            while let Some(report) = stock
                .reports
                .get(stock.next_report)
                .filter(|r| r.ann_date <= date)
            {
                stock.history.disclose(report);
                stock.next_report += 1;
            }
            stock.history.observe(ret, market, suspended, turnover);
            if date >= self.start {
                raw.push(stock.history.values(cap, pb));
            }
        }
        if date < self.start {
            return Ok(None);
        }
        let (clipped, max_quantization_error) =
            standardize::apply(&mut rows, &circ_caps, &raw).map_err(|e| format!("{date}: {e}"))?;
        self.pending.push_back(Frame {
            quotes,
            circ_caps,
            day: Day {
                date,
                rows,
                returns: Vec::new(),
                skipped: Vec::new(),
                clipped,
                max_quantization_error,
            },
        });
        Ok(if self.pending.len() > 2 {
            self.settle()
        } else {
            None
        })
    }

    /// Drain only after the last published session, leaving future labels absent.
    pub fn settle(&mut self) -> Option<Day> {
        let Frame {
            mut day,
            circ_caps,
            quotes,
        } = self.pending.pop_front()?;
        for kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
            let horizon = if kind == Cne5ReturnKind::C2c { 1 } else { 2 };
            if self.pending.len() < horizon {
                day.skipped.push((kind, "unsettled"));
                continue;
            }
            let returns = day
                .rows
                .iter()
                .map(|row| {
                    let id = row.security_id;
                    let entry = self.pending[0].quotes.get(&id);
                    match kind {
                        Cne5ReturnKind::C2c => ratio(entry?.close, quotes.get(&id)?.close),
                        Cne5ReturnKind::O2o => {
                            let first = entry.filter(|q| q.buyable)?;
                            let exit = self.pending[1]
                                .quotes
                                .get(&id)
                                .filter(|q| q.trading)
                                .map_or(first.close, |q| q.open);
                            ratio(exit, first.open)
                        }
                    }
                })
                .collect::<Vec<_>>();
            match regression::fit(&mut day.rows, &circ_caps, &returns, kind) {
                Ok(r) => day.returns.push(r),
                Err(why) => day.skipped.push((kind, why)),
            }
        }
        Some(day)
    }
}
