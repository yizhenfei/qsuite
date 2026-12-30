//! Per-security point-in-time descriptors in the order used by standardize.
#![expect(
    clippy::float_arithmetic,
    reason = "CNE5 return statistics and dimensionless descriptors use double precision"
)]

use qsuite_core::{Decimal, FinancialReport};
use rust_decimal::prelude::ToPrimitive;

mod financial;
mod returns;
#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct History {
    prices: returns::Series,
    reports: financial::Reports,
}

fn number(value: Option<Decimal>) -> f64 {
    value.and_then(|x| x.to_f64()).unwrap_or(f64::NAN)
}

fn positive(value: Option<Decimal>) -> f64 {
    number(value.filter(|&x| x > Decimal::ZERO))
}

impl History {
    pub(super) fn observe(
        &mut self,
        return_: Option<f64>,
        market: Option<f64>,
        suspended: bool,
        turnover: Option<Decimal>,
    ) {
        self.prices.observe(return_, market, suspended, turnover);
    }

    /// The caller advances disclosures in (ann_date, end_date, update_flag) order.
    pub(super) fn disclose(&mut self, report: &FinancialReport) {
        self.reports.disclose(report);
    }

    pub(super) fn values(&self, cap: Option<Decimal>, pb: Option<Decimal>) -> [f64; 17] {
        let cap = positive(cap);
        let [beta, rstr, dastd, cmra, hsigma, stom, stoq, stoa] = self.prices.values();
        let [btop, etop, cetop, egro, sgro, mlev, dtoa, blev] = self.reports.values(cap, pb);
        [
            cap.ln(),
            beta,
            rstr,
            dastd,
            cmra,
            hsigma,
            btop,
            stom,
            stoq,
            stoa,
            etop,
            cetop,
            egro,
            sgro,
            mlev,
            dtoa,
            blev,
        ]
        .map(|x| if x.is_finite() { x } else { f64::NAN })
    }
}
