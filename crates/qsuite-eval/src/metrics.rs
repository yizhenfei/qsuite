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
pub(crate) fn ranks(x: &[f64]) -> Vec<f64> {
    let mut order: Vec<_> = (0..x.len()).collect();
    order.sort_by(|&a, &b| x[a].total_cmp(&x[b]));
    let mut r = vec![0.0; x.len()];
    let mut start = 0;
    while start < x.len() {
        let mut end = start + 1;
        while end < x.len() && x[order[end]] == x[order[start]] {
            end += 1;
        }
        for &i in &order[start..end] {
            r[i] = (start + end - 1) as f64 / (2.0 * (x.len() - 1) as f64);
        }
        start = end;
    }
    r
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
fn median(mut x: Vec<f64>) -> f64 {
    x.sort_by(f64::total_cmp);
    (x[(x.len() - 1) / 2] + x[x.len() / 2]) / 2.0
}
pub(crate) fn ic_period(
    sample: &Sample<'_>,
    t: usize,
    h: usize,
    obs: &Observation<'_>,
    alpha: &[f64],
) -> Option<IcPeriodRow> {
    let (mut x, y): (Vec<_>, Vec<_>) = obs
        .members
        .iter()
        .filter_map(|&i| {
            let f = sample.limits[t][i];
            if f.up() || f.suspended() || f.delisted() {
                return None;
            }
            period_return(sample.price(t, i), sample.price(t + h, i)).map(|v| (alpha[i], v))
        })
        .unzip();
    if x.len() < 10 {
        return None;
    }
    let rank_ic = pearson(&ranks(&x), &ranks(&y));
    let mid = median(x.clone());
    let bound = 3.0 * 1.4826 * median(x.iter().map(|v| (v - mid).abs()).collect());
    for v in &mut x {
        *v = v.clamp(mid - bound, mid + bound);
    }
    Some(IcPeriodRow {
        obs_date: obs.date,
        sample_count: x.len(),
        ic: pearson(&x, &y),
        rank_ic,
    })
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
