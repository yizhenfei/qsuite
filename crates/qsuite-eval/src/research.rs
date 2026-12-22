#![allow(clippy::float_arithmetic)]

use crate::{
    EvalConfig, EvalContext, IcSummary, QuantileSummary, health,
    metrics::{self, RankCorrelation},
    neutralize::CrossSectionNeutralizer,
    sim::{self, period_return},
    universe::{Observation, Sample},
};
use qsuite_factor::BuiltinField::{AdjClose, Amount, CircCap};
use qsuite_factor_types::eval::ResearchMetrics;

#[derive(Default)]
struct Average {
    sum: f64,
    n: usize,
}

impl Average {
    fn push(&mut self, v: f64) {
        if v.is_finite() {
            self.sum += v;
            self.n += 1;
        }
    }
    fn mean(&self) -> Option<f64> {
        (self.n != 0).then(|| self.sum / self.n as f64)
    }
}

#[derive(Default)]
struct Head {
    returns: Vec<f64>,
    turnover: Average,
    previous: Vec<f64>,
}

impl Head {
    fn rebalance(&mut self, selected: &[usize], returns: &[f64], benchmark: f64, drift: bool) {
        let target = 1.0 / selected.len() as f64;
        let mean = selected.iter().map(|&i| returns[i]).sum::<f64>() * target;
        self.returns.push(mean - benchmark);
        if !self.previous.is_empty() {
            // Half the L1 distance of two fully invested portfolios is 1 - overlap.
            let common = selected
                .iter()
                .map(|&i| target.min(self.previous[i]))
                .sum::<f64>();
            self.turnover.push((1.0 - common).clamp(0., 1.));
        }
        self.previous.resize(returns.len(), 0.);
        self.previous.fill(0.);
        for &i in selected {
            self.previous[i] = if drift {
                target * (1.0 + returns[i]) / (1.0 + mean)
            } else {
                target
            };
        }
    }

    fn finish(self, h: usize, ann: f64) -> (Option<f64>, Option<f64>, Option<f64>) {
        let summary = metrics::ic_summary_with_ann(self.returns, h, ann);
        (
            summary.mean.map(|m| m * ann / h as f64),
            summary.annualized_ir,
            self.turnover.mean(),
        )
    }
}

#[derive(Default)]
struct Exposure {
    ranks: RankCorrelation,
    x: Vec<f64>,
    y: Vec<f64>,
    size: Average,
    liquidity: Average,
    volatility: Average,
}

impl Exposure {
    fn correlation(
        &mut self,
        obs: &Observation<'_>,
        value: impl Fn(usize) -> Option<f64>,
    ) -> Option<f64> {
        self.x.clear();
        self.y.clear();
        for &i in &obs.members {
            if let Some(v) = value(i).filter(|v| v.is_finite()) {
                self.x.push(obs.signal[i]);
                self.y.push(v);
            }
        }
        let variable = |values: &[f64]| {
            values
                .iter()
                .any(|x| x.partial_cmp(&values[0]) != Some(std::cmp::Ordering::Equal))
        };
        if self.x.len() < 30 || !variable(&self.x) || !variable(&self.y) {
            return None;
        }
        Some(
            self.ranks
                .correlation_and_x_median(&self.x, &self.y)
                .0
                .clamp(-1., 1.),
        )
    }

    fn observe(&mut self, ctx: &EvalContext<'_>, obs: &Observation<'_>, first: usize, day: usize) {
        if obs.members.len() < 30 {
            return;
        }
        // Keep the window independent of other expressions' warmup in a shared panel.
        let t = ctx.panel.eval_start_idx + first + day;
        let columns = &ctx.panel.loaded.numeric;
        if let Some(cap) = columns.get(&CircCap)
            && let Some(r) = self.correlation(obs, |i| {
                let v = cap.row(t)[i];
                (v >= 0.).then(|| v.ln_1p())
            })
        {
            self.size.push(r);
        }
        if day >= 19
            && let Some(amount) = columns.get(&Amount)
            && let Some(r) = self.correlation(obs, |i| {
                Some((t - 19..=t).map(|d| amount.row(d)[i]).sum::<f64>() / 20.)
            })
        {
            self.liquidity.push(r);
        }
        if day >= 20
            && let Some(close) = columns.get(&AdjClose)
            && let Some(r) = self.correlation(obs, |i| {
                let (mut mean, mut m2) = (0., 0.);
                for d in t - 19..=t {
                    let x = period_return(close.row(d - 1)[i], close.row(d)[i])?;
                    let delta = x - mean;
                    mean += delta / (d + 20 - t) as f64;
                    m2 += delta * (x - mean);
                }
                Some((m2 / 19.).sqrt())
            })
        {
            self.volatility.push(r);
        }
    }
}

pub(crate) fn summarize(
    ctx: &EvalContext<'_>,
    sample: &Sample<'_>,
    config: &EvalConfig,
    primary: &IcSummary,
    quantiles: Option<&QuantileSummary>,
) -> ResearchMetrics {
    let ann = config.periods_per_year.unwrap_or(metrics::ANN);
    let ic = |h| {
        if h == config.ic_horizon {
            return primary.clone();
        }
        let c = EvalConfig {
            ic_horizon: h,
            quantiles: false,
            ..config.clone()
        };
        sim::prepare_ic(sample, &c, ctx.mode(), None)
            .0
            .summary_with_ann(h, ann)
    };
    let [one, five, ten, twenty] = [1, 5, 10, 20].map(ic);
    let days = &sample.observations[sample.first..];
    let width = sample.prices[0].len();
    let mut neutralizer = CrossSectionNeutralizer::default();
    let mut alpha = vec![0.; width];
    let mut returns = vec![0.; width];
    let mut sorted = Vec::with_capacity(width);
    let mut exposure = Exposure::default();
    let mut heads: [[Head; 2]; 4] = Default::default();
    let mut custom_head: Option<(qsuite_factor_types::eval::HeadEvalSpec, Head)> =
        config.custom_head.map(|spec| (spec, Head::default()));
    let mut pool = Average::default();
    for (t, obs) in days.iter().enumerate() {
        pool.push(obs.members.len() as f64);
        exposure.observe(ctx, obs, sample.first, t);
        sim::prepare_alpha(obs, ctx.mode(), &mut neutralizer, &mut alpha);
        sorted.clone_from(&obs.members);
        sorted.sort_unstable_by(|&a, &b| alpha[b].total_cmp(&alpha[a]).then(a.cmp(&b)));
        for (h, pair) in [1, 5, 10, 20].into_iter().zip(&mut heads) {
            if t % h != 0 || t + h >= sample.prices.len() {
                continue;
            }
            if sorted.is_empty() {
                for head in pair {
                    head.previous.clear();
                }
                continue;
            }
            let mut sum = 0.;
            for &i in &obs.members {
                let r = period_return(sample.price(t, i), sample.price(t + h, i)).unwrap_or(0.);
                returns[i] = r;
                sum += r;
            }
            let benchmark = sum / sorted.len() as f64;
            for (divisor, head) in [20, 10].into_iter().zip(pair) {
                head.rebalance(
                    &sorted[..sorted.len().div_ceil(divisor)],
                    &returns,
                    benchmark,
                    h > 1,
                );
            }
        }
        if let Some((spec, head)) = custom_head.as_mut() {
            let h = spec.horizon;
            if t % h == 0 && t + h < sample.prices.len() {
                if sorted.is_empty() {
                    head.previous.clear();
                } else {
                    let mut sum = 0.;
                    for &i in &obs.members {
                        let r =
                            period_return(sample.price(t, i), sample.price(t + h, i)).unwrap_or(0.);
                        returns[i] = r;
                        sum += r;
                    }
                    let benchmark = sum / sorted.len() as f64;
                    let top_k = ((sorted.len() as f64) * spec.head_quantile)
                        .ceil()
                        .clamp(1.0, sorted.len() as f64) as usize;
                    head.rebalance(&sorted[..top_k], &returns, benchmark, h > 1);
                }
            }
        }
    }
    let [[a1, b1], [a5, b5], [a10, b10], [a20, b20]] = heads;
    let (top5_ann_excess, top5_ir, top5_one_sided_turnover) = a1.finish(1, ann);
    let (top10_ann_excess, top10_ir, top10_one_sided_turnover) = b1.finish(1, ann);
    let (top5_ann_excess_5d, top5_ir_5d, top5_one_sided_turnover_5d) = a5.finish(5, ann);
    let (top10_ann_excess_5d, top10_ir_5d, top10_one_sided_turnover_5d) = b5.finish(5, ann);
    let (top5_ann_excess_10d, top5_ir_10d, top5_one_sided_turnover_10d) = a10.finish(10, ann);
    let (top10_ann_excess_10d, top10_ir_10d, top10_one_sided_turnover_10d) = b10.finish(10, ann);
    let (top5_ann_excess_20d, top5_ir_20d, top5_one_sided_turnover_20d) = a20.finish(20, ann);
    let (top10_ann_excess_20d, top10_ir_20d, top10_one_sided_turnover_20d) = b20.finish(20, ann);
    let (custom_head_ann_excess, custom_head_ir, custom_head_one_sided_turnover) = custom_head
        .map(|(spec, head)| head.finish(spec.horizon, ann))
        .unwrap_or((None, None, None));
    let universe = ctx.avg_universe_size();
    ResearchMetrics {
        rank_ic_1d: one.mean,
        rank_ic_ir_1d: one.ir,
        rank_ic_ir_ann_1d: one.annualized_ir,
        rank_ic_5d: five.mean,
        rank_ic_ir_5d: five.ir,
        rank_ic_ir_ann_5d: five.annualized_ir,
        rank_ic_10d: ten.mean,
        rank_ic_ir_10d: ten.ir,
        rank_ic_ir_ann_10d: ten.annualized_ir,
        rank_ic_20d: twenty.mean,
        rank_ic_ir_20d: twenty.ir,
        rank_ic_ir_ann_20d: twenty.annualized_ir,
        ic_decay_5d: one
            .mean
            .filter(|m| m.abs() >= 1e-6)
            .zip(five.mean)
            .map(|(a, b)| b / a),
        top5_ann_excess,
        top5_ir,
        top5_one_sided_turnover,
        top10_ann_excess,
        top10_ir,
        top10_one_sided_turnover,
        top5_ann_excess_5d,
        top5_ir_5d,
        top5_one_sided_turnover_5d,
        top5_ann_excess_10d,
        top5_ir_10d,
        top5_one_sided_turnover_10d,
        top5_ann_excess_20d,
        top5_ir_20d,
        top5_one_sided_turnover_20d,
        top10_ann_excess_5d,
        top10_ir_5d,
        top10_one_sided_turnover_5d,
        top10_ann_excess_10d,
        top10_ir_10d,
        top10_one_sided_turnover_10d,
        top10_ann_excess_20d,
        top10_ir_20d,
        top10_one_sided_turnover_20d,
        q1_spread_share: quantiles
            .filter(|q| q.top_bottom_spread_ann > 0.)
            .map(|q| q.buckets[0].ann_excess_return / q.top_bottom_spread_ann)
            .filter(|x| x.is_finite()),
        corr_size: exposure.size.mean(),
        corr_liq: exposure.liquidity.mean(),
        corr_vol: exposure.volatility.mean(),
        coverage: pool.mean().filter(|_| universe > 0.).map(|p| p / universe),
        tie_ratio: Some(health::ties(days)),
        rank_autocorr_1d: health::autocorrelation(days),
        custom_head_ann_excess,
        custom_head_ir,
        custom_head_one_sided_turnover,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_factor_types::eval::{HeadEvalSpec, annualization_periods};

    #[test]
    fn dynamic_annualization_periods_match_market_and_interval() {
        assert_eq!(
            annualization_periods("cn_a", "1d").to_bits(),
            242.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods("crypto", "1d").to_bits(),
            365.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods("crypto", "4h").to_bits(),
            2_190.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods("crypto", "1h").to_bits(),
            8_760.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods("crypto", "15m").to_bits(),
            35_040.0_f64.to_bits()
        );
    }

    #[test]
    fn custom_head_eval_populates_ann_excess_ir_and_turnover() {
        let mut head = Head::default();
        let returns = [0.02, 0.01, -0.01, 0.0];
        head.rebalance(&[0, 1], &returns, 0.0, true);
        head.rebalance(&[0, 2], &returns, 0.0, true);
        head.rebalance(&[0, 1], &returns, 0.0, true);
        let (ann_excess, ir, turnover) = head.finish(5, 365.0);
        assert!(ann_excess.is_some_and(|v| v > 0.0 && v.is_finite()));
        assert!(ir.is_some_and(f64::is_finite));
        assert!(turnover.is_some_and(|v| (0.0..=1.0).contains(&v)));
        let spec = HeadEvalSpec {
            horizon: 5,
            head_quantile: 0.1,
        };
        assert_eq!(spec.horizon, 5);
    }
}
