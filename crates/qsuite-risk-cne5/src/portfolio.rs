//! Ex-post attribution of close-to-close portfolio returns.
#![expect(
    clippy::float_arithmetic,
    reason = "Dimensionless weights, returns and Carino linking"
)]
use qsuite_core::{
    Decimal, FutureContract, FutureContractId, SecurityId, TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, SECTOR_CODES, STYLE_NAMES},
};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// An as-of view, moved forward once per settlement day by the worker.
pub trait Market {
    fn prepare(&mut self, t: TradeDate, end: TradeDate) -> Result<(), String>;
    fn factors(&self) -> Option<&Cne5FactorReturnRow>;
    fn exposure(&self, id: SecurityId) -> Option<&Cne5ExposureRow>;
    fn is_stock(&self, id: SecurityId) -> Result<bool, String>;
    fn close_return(&self, id: SecurityId) -> Result<f64, String>;
    fn index_return(&self, id: SecurityId) -> Result<f64, String>;
    fn weights(&self, id: SecurityId) -> Result<&[(SecurityId, f64)], String>;
    fn future(&self, id: FutureContractId) -> Result<(&FutureContract, Decimal), String>;
}

#[derive(Debug)]
pub enum Holding {
    CashSecurity(SecurityId, Decimal),
    Future(FutureContractId, i64, Decimal),
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Attribution {
    pub portfolio_return: f64,
    pub benchmark_return: f64,
    pub country: f64,
    pub specific: f64,
    pub basis: f64,
    pub non_equity_and_cash: f64,
    pub execution: f64,
    pub benchmark_gap: f64,
    pub uncovered: f64,
    pub uncovered_weight: f64,
    pub style_exposure: [f64; 10],
    pub industry_exposure: [f64; 31],
    pub style_returns: [f64; 10],
    pub industry_returns: [f64; 31],
}

fn ratio(numerator: Decimal, denominator: Decimal) -> Result<f64, String> {
    numerator
        .checked_div(denominator)
        .and_then(|r| r.to_f64())
        .ok_or_else(|| "归因比率溢出".to_owned())
}

impl Attribution {
    pub fn explained(&self) -> f64 {
        self.country
            + self.specific
            + self.basis
            + self.non_equity_and_cash
            + self.style_returns.iter().sum::<f64>()
            + self.industry_returns.iter().sum::<f64>()
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.portfolio_return <= -1.0 || self.benchmark_return <= -1.0 {
            return Err("收益率不高于 -100%，无法进行 Carino 链接".into());
        }
        let gap = self.portfolio_return - self.benchmark_return - self.explained() - self.execution;
        if !gap.is_finite()
            || gap.abs() > 1e-10
            || !self.benchmark_gap.is_finite()
            || !self.uncovered.is_finite()
            || !self.uncovered_weight.is_finite()
            || self.uncovered_weight < 0.
            || self
                .style_exposure
                .iter()
                .chain(&self.industry_exposure)
                .any(|v| !v.is_finite())
        {
            return Err("CNE5 日收益归因未闭合".into());
        }
        Ok(())
    }

    // Exposure is always time averaged. Contributions use logarithmic weights only
    // after the individual phases have been combined into a single daily portfolio.
    fn add(&mut self, other: &Self, weight: f64, contribution: f64) {
        self.portfolio_return += other.portfolio_return * weight;
        self.benchmark_return += other.benchmark_return * weight;
        self.uncovered_weight += other.uncovered_weight * weight;
        self.country += other.country * contribution;
        self.specific += other.specific * contribution;
        self.basis += other.basis * contribution;
        self.non_equity_and_cash += other.non_equity_and_cash * contribution;
        self.execution += other.execution * contribution;
        self.benchmark_gap += other.benchmark_gap * contribution;
        self.uncovered += other.uncovered * contribution;
        for i in 0..10 {
            self.style_exposure[i] += other.style_exposure[i] * weight;
            self.style_returns[i] += other.style_returns[i] * contribution;
        }
        for i in 0..31 {
            self.industry_exposure[i] += other.industry_exposure[i] * weight;
            self.industry_returns[i] += other.industry_returns[i] * contribution;
        }
    }

    pub fn add_phase(&mut self, day: &Self, phases: usize) {
        let weight = 1.0 / phases as f64;
        self.add(day, weight, weight)
    }

    fn uncovered(&mut self, weight: f64, ret: f64) {
        self.uncovered_weight += weight.abs();
        self.uncovered += weight * ret;
        self.non_equity_and_cash += weight * ret;
    }

    fn stock(&mut self, market: &dyn Market, id: SecurityId, weight: f64) -> Result<(), String> {
        let (Some(x), Some(f)) = (market.exposure(id), market.factors()) else {
            self.uncovered(weight, market.close_return(id)?);
            return Ok(());
        };
        self.country += weight * f.country;
        let mut predicted = f.country;
        for i in 0..10 {
            let exposure = f64::from(x.styles[i]);
            self.style_exposure[i] += weight * exposure;
            self.style_returns[i] += weight * exposure * f.styles[i];
            predicted += exposure * f.styles[i];
        }
        if let Ok(i) = SECTOR_CODES.binary_search(&x.sector_code) {
            self.industry_exposure[i] += weight;
            self.industry_returns[i] += weight * f.industries[i];
            predicted += f.industries[i];
        }
        if let Some(residual) = x.specific_ret_c2c {
            self.specific += weight * residual;
        } else {
            self.uncovered(weight, market.close_return(id)? - predicted);
        }
        Ok(())
    }
}

pub fn attribute_day(
    market: &dyn Market,
    holdings: &[Holding],
    prev_equity: Decimal,
    equity: Decimal,
    benchmark: Option<SecurityId>,
) -> Result<Attribution, String> {
    if prev_equity <= Decimal::ZERO {
        return Err("上日总权益须为正".into());
    }
    let mut day = Attribution {
        portfolio_return: ratio(equity, prev_equity)? - 1.,
        ..Default::default()
    };
    let mut values = BTreeMap::<SecurityId, Decimal>::new();
    let mut indices = BTreeMap::<SecurityId, f64>::new();
    for holding in holdings {
        match *holding {
            Holding::CashSecurity(id, value) => {
                // Net accounts in currency units before converting to weights.
                let total = values.entry(id).or_default();
                *total = total
                    .checked_add(value)
                    .ok_or_else(|| format!("{id} 持仓市值溢出"))?;
            }
            Holding::Future(id, qty, settle) => {
                let (contract, next) = market.future(id)?;
                let notional = Decimal::from(qty)
                    .checked_mul(Decimal::from(contract.multiplier))
                    .and_then(|v| v.checked_mul(settle))
                    .ok_or_else(|| format!("{id} 名义市值溢出"))?;
                let w = ratio(notional, prev_equity)?;
                let pnl = w * (ratio(next, settle)? - 1.);
                if let Some(index) = contract.underlying_index {
                    *indices.entry(index).or_default() += w;
                    day.basis += pnl;
                } else {
                    day.non_equity_and_cash += pnl;
                }
            }
        }
    }
    let mut stocks = BTreeMap::<SecurityId, f64>::new();
    for (id, value) in values {
        let w = ratio(value, prev_equity)?;
        if market.is_stock(id)? {
            stocks.insert(id, w);
        } else {
            day.non_equity_and_cash += w * market.close_return(id)?;
        }
    }
    if let Some(index) = benchmark {
        day.benchmark_return = market.index_return(index)?;
        indices.entry(index).or_default();
    }
    for (index, futures) in indices {
        let is_benchmark = Some(index) == benchmark;
        let active = futures - if is_benchmark { 1. } else { 0. };
        let mut simulated = 0.;
        for &(id, w) in market.weights(index)? {
            if w > 0. {
                simulated += w * market.close_return(id)?;
                *stocks.entry(id).or_default() += w * active;
            }
        }
        day.basis -= futures * simulated;
        if is_benchmark {
            day.benchmark_gap = simulated - day.benchmark_return;
        }
    }
    for (id, w) in stocks {
        if w != 0. {
            day.stock(market, id, w)?;
        }
    }
    day.execution = day.portfolio_return - day.benchmark_return - day.explained();
    day.validate()?;
    Ok(day)
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    pub benchmark: Option<SecurityId>,
    pub manifest_id: String,
    pub full: Period,
    pub yearly: Vec<Period>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub monthly: Option<Vec<Period>>,
    pub uncovered_days: Vec<UncoveredDay>,
}
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UncoveredDay {
    pub trade_date: TradeDate,
    pub weight: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Detail {
    pub name: String,
    pub exposure: f64,
    pub contribution: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Period {
    pub period: String,
    pub trading_days: usize,
    pub portfolio_return: f64,
    pub benchmark_return: f64,
    pub excess_return: f64,
    pub country: f64,
    pub style: f64,
    pub industry: f64,
    pub specific: f64,
    pub basis: f64,
    pub non_equity_and_cash: f64,
    pub execution: f64,
    pub benchmark_gap: f64,
    pub uncovered: f64,
    pub uncovered_weight: f64,
    pub styles: Vec<Detail>,
    pub industries: Vec<Detail>,
}

fn k(p: f64, b: f64) -> f64 {
    if (p - b).abs() < 1e-12 {
        1.0 / (1.0 + p)
    } else if (p - b).abs() < (1. + b) * 0.5 {
        ((p - b) / (1. + b)).ln_1p() / (p - b)
    } else {
        (p.ln_1p() - b.ln_1p()) / (p - b)
    }
}

fn link(period: String, days: &[(TradeDate, Attribution)]) -> Result<Period, String> {
    let mut p = 0.;
    let mut b = 0.;
    for (date, day) in days {
        day.validate().map_err(|e| format!("{date} {e}"))?;
        p += day.portfolio_return.ln_1p();
        b += day.benchmark_return.ln_1p();
    }
    let (p, b) = (p.exp_m1(), b.exp_m1());
    let scale = k(p, b);
    let mut a = Attribution::default();
    for (_, d) in days {
        a.add(
            d,
            1. / days.len() as f64,
            k(d.portfolio_return, d.benchmark_return) / scale,
        );
    }
    a.portfolio_return = p;
    a.benchmark_return = b;
    a.validate().map_err(|e| format!("{period} {e}"))?;
    Ok(Period {
        period,
        trading_days: days.len(),
        portfolio_return: p,
        benchmark_return: b,
        excess_return: p - b,
        country: a.country,
        style: a.style_returns.iter().sum(),
        industry: a.industry_returns.iter().sum(),
        specific: a.specific,
        basis: a.basis,
        non_equity_and_cash: a.non_equity_and_cash,
        execution: a.execution,
        benchmark_gap: a.benchmark_gap,
        uncovered: a.uncovered,
        uncovered_weight: a.uncovered_weight,
        styles: STYLE_NAMES
            .iter()
            .enumerate()
            .map(|(i, name)| Detail {
                name: name.to_string(),
                exposure: a.style_exposure[i],
                contribution: a.style_returns[i],
            })
            .collect(),
        industries: SECTOR_CODES
            .iter()
            .enumerate()
            .map(|(i, name)| Detail {
                name: name.to_string(),
                exposure: a.industry_exposure[i],
                contribution: a.industry_returns[i],
            })
            .collect(),
    })
}

pub fn summarize(
    days: &[(TradeDate, Attribution)],
    benchmark: Option<SecurityId>,
    manifest_id: String,
    monthly: bool,
) -> Result<Report, String> {
    if days.is_empty() {
        return Err("缺少共同归因交易日".into());
    }
    let full = link("full".into(), days)?;
    let yearly = days
        .chunk_by(|a, b| a.0.year() == b.0.year())
        .map(|g| link(g[0].0.year().to_string(), g))
        .collect::<Result<_, _>>()?;
    let monthly = monthly
        .then(|| {
            days.chunk_by(|a, b| (a.0.year(), a.0.month()) == (b.0.year(), b.0.month()))
                .map(|g| link(format!("{}-{:02}", g[0].0.year(), g[0].0.month()), g))
                .collect::<Result<_, _>>()
        })
        .transpose()?;
    let uncovered_days = days
        .iter()
        .filter_map(|(date, v)| {
            (v.uncovered_weight > 0.).then_some(UncoveredDay {
                trade_date: *date,
                weight: v.uncovered_weight,
            })
        })
        .collect();
    Ok(Report {
        benchmark,
        manifest_id,
        full,
        yearly,
        monthly,
        uncovered_days,
    })
}

#[cfg(test)]
mod tests;
