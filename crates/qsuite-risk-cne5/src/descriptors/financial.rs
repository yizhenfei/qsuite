use std::collections::BTreeMap;

use qsuite_core::{Decimal, FinancialReport, TradeDate};

use super::{number, positive};

#[derive(Default)]
pub(super) struct Reports {
    visible: BTreeMap<TradeDate, Period>,
    snapshot: Option<Snapshot>,
}

/// The CNE5 subset of the panel's sparse per-period financial projection.
#[derive(Default)]
struct Period {
    income: Option<Decimal>,
    cash_flow: Option<Decimal>,
    revenue: Option<Decimal>,
    total_revenue: Option<Decimal>,
    assets: Option<Decimal>,
    liabilities: Option<Decimal>,
    current_liabilities: Option<Decimal>,
    equity: Option<Decimal>,
}

impl Period {
    fn merge(&mut self, report: &FinancialReport) {
        self.income = report.n_income_attr_p.or(self.income);
        self.cash_flow = report.n_cashflow_act.or(self.cash_flow);
        self.revenue = report.revenue.or(self.revenue);
        self.total_revenue = report.total_revenue.or(self.total_revenue);
        self.assets = report.total_assets.or(self.assets);
        self.liabilities = report.total_liab.or(self.liabilities);
        self.current_liabilities = report.total_cur_liab.or(self.current_liabilities);
        self.equity = report.equity_attr_p.or(self.equity);
    }
}

struct Snapshot {
    equity: Option<Decimal>,
    income: Option<Decimal>,
    cash_flow: Option<Decimal>,
    egro: f64,
    sgro: f64,
    debt: Option<Decimal>,
    dtoa: f64,
    blev: f64,
}

fn annual(date: TradeDate) -> bool {
    (date.month(), date.day()) == (12, 31)
}

impl Reports {
    pub(super) fn disclose(&mut self, report: &FinancialReport) {
        self.visible
            .entry(report.end_date)
            .or_default()
            .merge(report);
        let latest = *self.visible.last_key_value().unwrap().0;
        // An older amendment can still affect today's TTM or the five annual periods.
        // Keep prior-year comparables for the current and upcoming quarters.
        let oldest_annual = self
            .visible
            .keys()
            .rev()
            .copied()
            .filter(|&d| annual(d))
            .nth(4);
        self.visible.retain(|&date, _| {
            if annual(date) {
                oldest_annual.is_none_or(|cutoff| date >= cutoff)
            } else {
                let (year, month, day) = date.to_ymd();
                (year + 1, month, day) >= latest.to_ymd()
            }
        });

        let current = &self.visible[&latest];
        let debt = current
            .liabilities
            .zip(current.current_liabilities)
            .map(|(total, short)| (total - short).max(Decimal::ZERO));
        self.snapshot = Some(Snapshot {
            equity: current.equity,
            income: self.ttm(latest, |p| p.income),
            cash_flow: self.ttm(latest, |p| p.cash_flow),
            egro: self.growth(|p| p.income),
            sgro: self.growth(|p| p.revenue.or(p.total_revenue)),
            debt,
            dtoa: number(current.liabilities) / positive(current.assets),
            blev: 1.0 + number(debt) / positive(current.equity),
        });
    }

    fn ttm(&self, date: TradeDate, metric: fn(&Period) -> Option<Decimal>) -> Option<Decimal> {
        let current = metric(&self.visible[&date])?;
        let (year, month, day) = date.to_ymd();
        match (month, day) {
            (12, 31) => Some(current),
            (3, 31) | (6, 30) | (9, 30) => {
                let prior = |m, d| {
                    metric(
                        self.visible
                            .get(&TradeDate::from_ymd(year - 1, m, d).ok()?)?,
                    )
                };
                Some(current + prior(12, 31)? - prior(month, day)?)
            }
            _ => None,
        }
    }

    fn growth(&self, metric: fn(&Period) -> Option<Decimal>) -> f64 {
        let (mut n, mut x, mut xx) = (0_i64, 0_i64, 0_i64);
        let (mut y, mut xy) = (Decimal::ZERO, Decimal::ZERO);
        for (&date, period) in &self.visible {
            if annual(date)
                && let Some(amount) = metric(period)
            {
                let year = i64::from(date.year());
                n += 1;
                x += year;
                xx += year * year;
                y += amount;
                xy += Decimal::from(year) * amount;
            }
        }
        // Keep calendar gaps and perform cancellation before converting to f64.
        if n < 3 || y.abs() <= Decimal::new(n, 6) {
            return f64::NAN;
        }
        let numerator = Decimal::from(n) * xy - Decimal::from(x) * y;
        number(Some(numerator)) / (n * xx - x * x) as f64 / (number(Some(y.abs())) / n as f64)
    }

    pub(super) fn values(&self, cap: f64, pb: Option<Decimal>) -> [f64; 8] {
        let btop = match self.snapshot.as_ref().and_then(|s| s.equity) {
            Some(equity) => positive(Some(equity)) / cap,
            None => positive(pb).recip(),
        };
        let mut values = [f64::NAN; 8];
        values[0] = btop;
        if let Some(s) = &self.snapshot {
            values[1..].copy_from_slice(&[
                number(s.income) / cap,
                number(s.cash_flow) / cap,
                s.egro,
                s.sgro,
                1.0 + number(s.debt) / cap,
                s.dtoa,
                s.blev,
            ]);
        }
        values
    }
}
