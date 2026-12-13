#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{
    DailyEvalRow,
    sim::period_return,
    universe::{Observation, Sample},
};
use qsuite_core::TradeDate;
use serde::{Deserialize, Serialize};
const ANN: f64 = 242.0;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcPeriodRow {
    #[serde(with = "crate::display_serde")]
    pub obs_date: TradeDate,
    pub sample_count: usize,
    pub ic: f64,
    pub rank_ic: f64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcSummary {
    pub periods: usize,
    pub mean: Option<f64>,
    pub std: Option<f64>,
    pub ir: Option<f64>,
    pub annualized_ir: Option<f64>,
    pub t_stat: Option<f64>,
    pub win_rate: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioMetrics {
    pub excess_pnl: f64,
    pub total_excess_return: f64,
    pub ann_excess_return: f64,
    pub ann_raw_return: f64,
    pub ann_excess_vol: Option<f64>,
    pub ir: Option<f64>,
    pub max_drawdown: f64,
    pub max_dd_days: usize,
    pub calmar: Option<f64>,
    pub win_days_ratio: f64,
    pub avg_long_count: f64,
    pub avg_pool_count: f64,
    pub one_sided_turnover: Option<f64>,
    pub two_sided_turnover: Option<f64>,
    pub margin_bps: Option<f64>,
    pub fitness: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YearlyMetrics {
    pub year: i32,
    pub trading_days: usize,
    #[serde(flatten, deserialize_with = "deserialize_yearly_portfolio")]
    pub metrics: PortfolioMetrics,
}

fn deserialize_yearly_portfolio<'de, D>(deserializer: D) -> Result<PortfolioMetrics, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let metrics = serde_json::Value::deserialize(deserializer)?;
    serde_json::from_value(metrics).map_err(serde::de::Error::custom)
}

impl std::ops::Deref for YearlyMetrics {
    type Target = PortfolioMetrics;
    fn deref(&self) -> &Self::Target {
        &self.metrics
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantileBucketMetrics {
    pub label: String,
    pub ann_excess_return: f64,
    pub ir: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantileSummary {
    pub buckets: [QuantileBucketMetrics; 5],
    pub top_bottom_spread_ann: f64,
    pub monotonicity_corr: Option<f64>,
}
fn mean(x: &[f64]) -> f64 {
    x.iter().sum::<f64>() / x.len() as f64
}
fn std(x: &[f64], avg: f64) -> Option<f64> {
    (x.len() > 1)
        .then(|| (x.iter().map(|v| (v - avg).powi(2)).sum::<f64>() / (x.len() - 1) as f64).sqrt())
}
fn ranks(x: &[f64]) -> Vec<f64> {
    let mut result = Vec::new();
    RankWorkspace::default().rank_into(x, &mut result);
    result
}

pub(crate) fn rank_fraction(start: usize, end: usize, len: usize) -> f64 {
    (start + end - 1) as f64 / (2.0 * (len - 1) as f64)
}
#[derive(Default)]
pub(crate) struct RankWorkspace {
    sorter: qsuite_factor::RankSorter,
    order: Vec<usize>,
}

impl RankWorkspace {
    pub(crate) fn rank_into(&mut self, x: &[f64], result: &mut Vec<f64>) {
        self.sort(x);
        self.fill_ranks(x, result);
    }

    pub(crate) fn sort(&mut self, x: &[f64]) -> &[usize] {
        self.order.clear();
        self.order.extend(0..x.len());
        self.sorter.sort(x, &mut self.order);
        &self.order
    }

    fn rank_subset(
        &mut self,
        values: &[f64],
        sorted: impl Iterator<Item = usize>,
        positions: &[u16],
        result: &mut Vec<f64>,
    ) {
        self.order.clear();
        self.order.extend(sorted.filter_map(|col| {
            let index = positions[col];
            (index != u16::MAX).then_some(usize::from(index))
        }));
        self.fill_ranks(values, result);
    }

    pub(crate) fn fill_ranks(&self, x: &[f64], result: &mut Vec<f64>) {
        let order = &self.order;
        debug_assert_eq!(order.len(), x.len());
        result.resize(x.len(), 0.0);
        let mut start = 0;
        while start < x.len() {
            let mut end = start + 1;
            while end < x.len() && x[order[end]] == x[order[start]] {
                end += 1;
            }
            let rank = rank_fraction(start, end, x.len());
            for &i in &order[start..end] {
                result[i] = rank;
            }
            start = end;
        }
    }
}
#[derive(Default, Clone, Copy)]
pub(crate) struct IcOrder<'a> {
    pub signal: Option<&'a [usize]>,
    pub returns: Option<(&'a [f64], &'a [u16])>,
}

#[derive(Default)]
pub(crate) struct RankCorrelation {
    workspace: RankWorkspace,
    x_ranks: Vec<f64>,
    y_ranks: Vec<f64>,
}

impl RankCorrelation {
    pub(crate) fn correlation_and_x_median(&mut self, x: &[f64], y: &[f64]) -> (f64, f64) {
        self.compute(x, y, IcOrder::default(), &[])
    }

    fn compute(
        &mut self,
        x: &[f64],
        y: &[f64],
        preordered: IcOrder<'_>,
        positions: &[u16],
    ) -> (f64, f64) {
        let n = x.len();
        debug_assert!(n >= 2 && n == y.len());
        if let Some(order) = preordered.signal {
            self.workspace
                .rank_subset(x, order.iter().copied(), positions, &mut self.x_ranks);
        } else {
            self.workspace.rank_into(x, &mut self.x_ranks);
        }
        let order = &self.workspace.order;
        let median = (x[order[(n - 1) / 2]] + x[order[n / 2]]) / 2.0;
        if let Some((_, order)) = preordered.returns {
            self.workspace.rank_subset(
                y,
                order.iter().copied().map(usize::from),
                positions,
                &mut self.y_ranks,
            );
        } else {
            self.workspace.rank_into(y, &mut self.y_ranks);
        }
        (pearson(&self.x_ranks, &self.y_ranks), median)
    }
}

pub(crate) fn pearson(x: &[f64], y: &[f64]) -> f64 {
    let (mx, my) = (mean(x), mean(y));
    let (mut xx, mut xy, mut yy) = (0.0, 0.0, 0.0);
    for (&a, &b) in x.iter().zip(y) {
        let dx = a - mx;
        let dy = b - my;
        xx += dx * dx;
        xy += dx * dy;
        yy += dy * dy;
    }
    let denom = (xx * yy).sqrt();
    if denom <= 1e-12 {
        0.0
    } else {
        (xy / denom).clamp(-1.0, 1.0)
    }
}
fn median(x: &mut [f64]) -> f64 {
    let n = x.len();
    let (lower, mid, _) = x.select_nth_unstable_by(n / 2, f64::total_cmp);
    let left = if n.is_multiple_of(2) {
        *lower.iter().max_by(|a, b| a.total_cmp(b)).unwrap()
    } else {
        *mid
    };
    (left + *mid) / 2.0
}

#[derive(Default)]
pub(crate) struct IcWorkspace {
    x: Vec<f64>,
    y: Vec<f64>,
    deviations: Vec<f64>,
    ranks: RankCorrelation,
    positions: Vec<u16>,
}

#[derive(Clone, Copy)]
pub(crate) struct RankedPeriod {
    pub(crate) rank_ic: f64,
    median: f64,
    count: usize,
}

impl IcWorkspace {
    pub(crate) fn sorter(&mut self) -> &mut qsuite_factor::RankSorter {
        &mut self.ranks.workspace.sorter
    }

    pub(crate) fn collect_pairs(
        &mut self,
        sample: &Sample<'_>,
        t: usize,
        h: usize,
        alpha: &[f64],
        returns: Option<&[f64]>,
        indexed: bool,
    ) {
        let obs = &sample.observations[sample.first + t];
        let Self {
            x, y, positions, ..
        } = self;
        x.clear();
        y.clear();
        if indexed {
            debug_assert!(u16::try_from(alpha.len()).is_ok());
            positions.clear();
            positions.resize(alpha.len(), u16::MAX);
        }
        for &i in &obs.members {
            let f = sample.limits[t][i];
            if f.up() || f.suspended() || f.delisted() {
                continue;
            }
            let v = if let Some(returns) = returns {
                let v = returns[i];
                if !v.is_finite() {
                    continue;
                }
                v
            } else {
                let Some(v) = period_return(sample.price(t, i), sample.price(t + h, i)) else {
                    continue;
                };
                v
            };
            if indexed {
                positions[i] = x.len() as u16;
            }
            x.push(alpha[i]);
            y.push(v);
        }
    }

    pub(crate) fn rank_period(
        &mut self,
        sample: &Sample<'_>,
        t: usize,
        h: usize,
        alpha: &[f64],
        orders: IcOrder<'_>,
    ) -> Option<RankedPeriod> {
        let indexed = orders.signal.is_some() || orders.returns.is_some();
        self.collect_pairs(
            sample,
            t,
            h,
            alpha,
            orders.returns.map(|(values, _)| values),
            indexed,
        );
        let Self {
            x,
            y,
            ranks,
            positions,
            ..
        } = self;
        if x.len() < 10 {
            return None;
        }
        let (rank_ic, median) = ranks.compute(x, y, orders, positions);
        Some(RankedPeriod {
            rank_ic,
            median,
            count: x.len(),
        })
    }

    pub(crate) fn finish_period(
        &mut self,
        obs: &Observation<'_>,
        rank: RankedPeriod,
    ) -> IcPeriodRow {
        let Self {
            x, y, deviations, ..
        } = self;
        debug_assert_eq!(rank.count, x.len());
        let mid = rank.median;
        deviations.clear();
        deviations.extend(x.iter().map(|v| (v - mid).abs()));
        let bound = 3.0 * 1.4826 * median(deviations);
        for v in x.iter_mut() {
            *v = v.clamp(mid - bound, mid + bound);
        }
        IcPeriodRow {
            obs_date: obs.date,
            sample_count: x.len(),
            ic: pearson(x, y),
            rank_ic: rank.rank_ic,
        }
    }
}

pub(crate) fn ic_summary(x: Vec<f64>, h: usize) -> IcSummary {
    let periods = x.len();
    let avg = (periods > 0).then(|| mean(&x));
    let std = avg.and_then(|m| std(&x, m));
    let ir = std.filter(|s| *s > 1e-15).map(|s| mean(&x) / s);
    IcSummary {
        periods,
        mean: avg,
        std,
        ir,
        annualized_ir: ir.map(|v| v * (ANN / h as f64).sqrt()),
        t_stat: ir.map(|v| v * (periods as f64).sqrt()),
        win_rate: avg.map(|_| x.iter().filter(|&&v| v > 0.0).count() as f64 / periods as f64),
    }
}
pub(crate) fn portfolio(rows: &[DailyEvalRow], book: f64, skip_build: bool) -> PortfolioMetrics {
    let l = rows.len() as f64;
    let returns: Vec<_> = rows.iter().map(|r| r.excess_pnl / book).collect();
    let avg = mean(&returns);
    let vol = std(&returns, avg);
    let ir = vol.filter(|s| *s > 1e-15).map(|s| avg / s * ANN.sqrt());
    let excess_pnl = rows.iter().map(|r| r.excess_pnl).sum::<f64>();
    let ann = excess_pnl / book / l * ANN;
    let (mut c, mut peak, mut dd) = (0.0, 0.0_f64, 0.0_f64);
    let (mut duration, mut longest) = (0, 0);
    for r in rows {
        c += r.excess_pnl;
        peak = peak.max(c);
        dd = dd.max((peak - c) / book);
        if c < peak - 1e-12 {
            duration += 1;
            longest = longest.max(duration);
        } else {
            duration = 0;
        }
    }
    let reb = &rows[usize::from(skip_build)..];
    let turnover = (!reb.is_empty())
        .then(|| reb.iter().map(|r| r.two_sided_turnover).sum::<f64>() / reb.len() as f64);
    let traded = reb.iter().map(|r| r.two_sided_turnover * book).sum::<f64>();
    PortfolioMetrics {
        excess_pnl,
        total_excess_return: excess_pnl / book,
        ann_excess_return: ann,
        ann_raw_return: rows.iter().map(|r| r.raw_pnl).sum::<f64>() / book / l * ANN,
        ann_excess_vol: vol.map(|s| s * ANN.sqrt()),
        ir,
        max_drawdown: dd,
        max_dd_days: longest,
        calmar: (dd > 1e-15).then(|| ann / dd),
        win_days_ratio: rows.iter().filter(|r| r.excess_pnl > 0.0).count() as f64 / l,
        avg_long_count: rows.iter().map(|r| r.long_count).sum::<usize>() as f64 / l,
        avg_pool_count: rows.iter().map(|r| r.pool_count).sum::<usize>() as f64 / l,
        one_sided_turnover: turnover.map(|v| v / 2.0),
        two_sided_turnover: turnover,
        margin_bps: (traded > 1e-12)
            .then(|| reb.iter().map(|r| r.excess_pnl).sum::<f64>() / traded * 10000.0),
        fitness: turnover
            .zip(ir)
            .map(|(v, s)| s * (ann.abs() / v.max(0.125)).sqrt()),
    }
}
pub(crate) fn yearly(rows: &[DailyEvalRow], book: f64) -> Vec<YearlyMetrics> {
    rows.chunk_by(|a, b| a.date.year() == b.date.year())
        .enumerate()
        .map(|(i, year)| YearlyMetrics {
            year: year[0].date.year(),
            trading_days: year.len(),
            metrics: portfolio(year, book, i == 0),
        })
        .collect()
}
pub(crate) fn quantiles(series: [Vec<f64>; 5]) -> QuantileSummary {
    let buckets = std::array::from_fn(|i| {
        let avg = mean(&series[i]);
        QuantileBucketMetrics {
            label: format!("Q{}", i + 1),
            ann_excess_return: avg * ANN,
            ir: std(&series[i], avg)
                .filter(|s| *s > 1e-15)
                .map(|s| avg / s * ANN.sqrt()),
        }
    });
    let returns = buckets.each_ref().map(|q| q.ann_excess_return);
    QuantileSummary {
        buckets,
        top_bottom_spread_ann: returns[0] - returns[4],
        monotonicity_corr: Some(pearson(&ranks(&returns), &[1.0, 0.75, 0.5, 0.25, 0.0])),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranks_and_medians_match_stable_sort_across_reused_rows() {
        let mut correlation = RankCorrelation::default();
        let cases = [
            -0.0,
            0.0,
            0.0,
            -1e-290,
            2.0,
            2.0,
            1.0,
            f64::MAX,
            -f64::MAX,
            f64::NAN,
            f64::NAN,
        ];
        for n in [1007, 10, 2, 3, 11, 129, 20, 8, 7, 4] {
            let x: Vec<_> = (0..n).map(|i| cases[i % cases.len()]).collect();
            let mut order: Vec<_> = (0..n).collect();
            order.sort_by(|&i, &j| x[i].total_cmp(&x[j]));
            let left = x[order[(n - 1) / 2]];
            let right = x[order[n / 2]];
            let expected = ((left + right) / 2.0).to_bits();
            assert_eq!(median(&mut x.clone()).to_bits(), expected);
            let y: Vec<_> = (0..n).map(|i| i as f64).collect();
            let (_, mid) = correlation.correlation_and_x_median(&x, &y);
            assert_eq!(mid.to_bits(), expected);
            for (pos, &i) in order.iter().enumerate() {
                let lo = order[..pos]
                    .iter()
                    .rev()
                    .take_while(|&&j| x[i] == x[j])
                    .count();
                let hi = order[pos + 1..]
                    .iter()
                    .take_while(|&&j| x[i] == x[j])
                    .count();
                let rank = (pos - lo + pos + hi) as f64 / (2.0 * (n - 1) as f64);
                assert_eq!(correlation.x_ranks[i].to_bits(), rank.to_bits());
            }
        }
    }
}
