#![allow(clippy::float_arithmetic)]

use crate::{
    EvalConfig, EvalContext, IcSummary, NeutralizeMode, QuantileSummary, health,
    metrics::{self, RankCorrelation},
    neutralize::CrossSectionNeutralizer,
    sim::{self, period_return},
    universe::{Observation, Sample},
};
use qsuite_factor::BuiltinField::{AdjClose, Amount, CircCap};
use qsuite_factor_types::eval::ResearchMetrics;
use qsuite_factor_types::gate::StyleGateConfig;

pub(crate) const HORIZONS: [usize; 4] = [1, 5, 10, 20];

/// Annualized excess return, annualized information ratio and one-sided turnover.
pub type HeadMetrics = (Option<f64>, Option<f64>, Option<f64>);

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
        (self.n != 0).then_some(self.sum / self.n as f64)
    }
}

#[derive(Default)]
pub(crate) struct Head {
    returns: Vec<f64>,
    turnover: Average,
    previous: Vec<f64>,
}

impl Head {
    pub(crate) fn rebalance(
        &mut self,
        selected: &[usize],
        returns: &[f64],
        benchmark: f64,
        drift: bool,
        fee_rate: f64,
    ) {
        let target = 1.0 / selected.len() as f64;
        let mean = selected.iter().map(|&i| returns[i]).sum::<f64>() * target;
        let one_sided = if !self.previous.is_empty() {
            // Half the L1 distance of two fully invested portfolios is 1 - overlap.
            let common = selected
                .iter()
                .map(|&i| target.min(self.previous[i]))
                .sum::<f64>();
            let u = (1.0 - common).clamp(0., 1.);
            self.turnover.push(u);
            Some(u)
        } else {
            None
        };
        if fee_rate > 0.0 {
            let cost = match one_sided {
                None => fee_rate,
                Some(u) => 2.0 * u * fee_rate,
            };
            self.returns.push((mean - benchmark) - cost);
        } else {
            self.returns.push(mean - benchmark);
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

    pub(crate) fn finish(self, h: usize, ann: f64) -> HeadMetrics {
        let summary = metrics::ic_summary_with_ann(self.returns, h, ann);
        (
            summary.mean.map(|m| m * ann / h as f64),
            summary.annualized_ir,
            self.turnover.mean(),
        )
    }
}

enum HeadSize {
    Top5,
    Top10,
    Custom(f64),
}

impl HeadSize {
    fn count(self, n: usize) -> usize {
        match self {
            Self::Top5 => n.div_ceil(20),
            Self::Top10 => n.div_ceil(10),
            Self::Custom(q) => ((n as f64) * q).ceil().clamp(1.0, n as f64) as usize,
        }
    }
}

struct HeadWorkspace {
    neutralizer: CrossSectionNeutralizer,
    alpha: Vec<f64>,
    returns: Vec<f64>,
    sorted: Vec<usize>,
}

impl HeadWorkspace {
    fn new(width: usize) -> Self {
        Self {
            neutralizer: CrossSectionNeutralizer::default(),
            alpha: vec![0.; width],
            returns: vec![0.; width],
            sorted: Vec::with_capacity(width),
        }
    }

    fn rank(&mut self, obs: &Observation<'_>, mode: NeutralizeMode, needed: usize) {
        sim::prepare_alpha(obs, mode, &mut self.neutralizer, &mut self.alpha);
        self.sorted.clone_from(&obs.members);
        let by_rank =
            |&a: &usize, &b: &usize| self.alpha[b].total_cmp(&self.alpha[a]).then(a.cmp(&b));
        // The column tiebreaker makes the prefix unique. Sort it before summing
        // returns and turnover so both use the full report's accumulation order.
        if needed < self.sorted.len() {
            self.sorted.select_nth_unstable_by(needed, by_rank);
            self.sorted.truncate(needed);
        }
        self.sorted.sort_unstable_by(by_rank);
    }

    fn rebalance<'a>(
        &mut self,
        sample: &Sample<'_>,
        obs: &Observation<'_>,
        t: usize,
        h: usize,
        fee_rate: f64,
        heads: impl IntoIterator<Item = (&'a mut Head, HeadSize)>,
    ) {
        let n = obs.members.len();
        if n == 0 {
            for (head, _) in heads {
                head.previous.clear();
            }
            return;
        }
        // Accumulate the benchmark in universe order, the portfolio in rank order.
        let mut sum = 0.;
        for &i in &obs.members {
            let r = period_return(sample.price(t, i), sample.price(t + h, i)).unwrap_or(0.);
            self.returns[i] = r;
            sum += r;
        }
        let benchmark = sum / n as f64;
        for (head, size) in heads {
            let count = size.count(n);
            head.rebalance(
                &self.sorted[..count],
                &self.returns,
                benchmark,
                h > 1,
                fee_rate,
            );
        }
    }
}

fn is_rebalance(sample: &Sample<'_>, t: usize, h: usize) -> bool {
    t.is_multiple_of(h) && t + h < sample.prices.len()
}

/// Pair trade dates relative to the sample with their signal row after the decay prefix.
pub(crate) fn top5_observations(
    ctx: &EvalContext<'_>,
    h: usize,
) -> impl Iterator<Item = (usize, usize)> {
    let end = ctx.prices.len().saturating_sub(h);
    ctx.sample_observation_range()
        .take(end)
        .enumerate()
        .step_by(h)
}

pub(crate) fn top5(
    ctx: &EvalContext<'_>,
    values: &[f64],
    warmup_days: usize,
    h: usize,
    config: &EvalConfig,
) -> HeadMetrics {
    let sample = ctx.sample_window(warmup_days);
    let mut workspace = HeadWorkspace::new(sample.prices[0].len());
    let mut head = Head::default();
    let mut members = Vec::new();
    let fee_rate = {
        let bps = crate::normalize_fee_bps(config.fee_bps);
        if bps > 0.0 { bps / 10_000.0 } else { 0.0 }
    };
    for (t, o) in top5_observations(ctx, h) {
        let obs = ctx.observation_at(values, o, members);
        workspace.rank(&obs, ctx.mode(), HeadSize::Top5.count(obs.members.len()));
        workspace.rebalance(&sample, &obs, t, h, fee_rate, [(&mut head, HeadSize::Top5)]);
        members = obs.members;
    }
    head.finish(h, config.periods_per_year.unwrap_or(metrics::ANN))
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

    fn observe(
        &mut self,
        ctx: &EvalContext<'_>,
        obs: &Observation<'_>,
        first: usize,
        day: usize,
        gate: Option<&StyleGateConfig>,
    ) {
        if obs.members.len() < 30 {
            return;
        }
        // Keep the window independent of other expressions' warmup in a shared panel.
        let t = ctx.panel.eval_start_idx + first + day;
        let columns = &ctx.panel.loaded.numeric;
        if gate.is_none_or(|g| {
            g.min_corr_size.is_some() || g.max_corr_size.is_some() || g.max_abs_corr_size.is_some()
        }) && let Some(cap) = columns.get(&CircCap)
            && let Some(r) = self.correlation(obs, |i| {
                let v = cap.row(t)[i];
                (v >= 0.).then(|| v.ln_1p())
            })
        {
            self.size.push(r);
        }
        if gate.is_none()
            && day >= 19
            && let Some(amount) = columns.get(&Amount)
            && let Some(r) = self.correlation(obs, |i| {
                Some((t - 19..=t).map(|d| amount.row(d)[i]).sum::<f64>() / 20.)
            })
        {
            self.liquidity.push(r);
        }
        if day >= 20
            && gate.is_none_or(|g| {
                g.min_corr_vol.is_some() || g.max_corr_vol.is_some() || g.max_abs_corr_vol.is_some()
            })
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

/// Use exactly the report's daily rank correlations on the training sample.
/// GP fitness uses |ICIR| when sign flips are enabled, so the gate sees that
/// direction too. Keep the raw signal and signed IC for validation unchanged.
pub(crate) fn passes_gp_style_gate(
    ctx: &EvalContext<'_>,
    sample: &Sample<'_>,
    gate: &StyleGateConfig,
    flip: bool,
) -> bool {
    if gate.is_empty() {
        return true;
    }
    let mut exposure = Exposure::default();
    for (day, obs) in sample.observations[sample.first..].iter().enumerate() {
        exposure.observe(ctx, obs, sample.first, day, Some(gate));
    }
    let orient = |v: f64| if flip { -v } else { v };
    gate.failures(
        exposure.volatility.mean().map(orient),
        exposure.size.mean().map(orient),
    )
    .is_empty()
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
    let [one, five, ten, twenty] = HORIZONS.map(ic);
    let days = &sample.observations[sample.first..];
    let mut workspace = HeadWorkspace::new(sample.prices[0].len());
    let mut exposure = Exposure::default();
    let mut heads: [[Head; 2]; 4] = Default::default();
    let mut custom_head: Option<(qsuite_factor_types::eval::HeadEvalSpec, Head)> =
        config.custom_head.map(|spec| (spec, Head::default()));
    let fee_rate = {
        let bps = crate::normalize_fee_bps(config.fee_bps);
        if bps > 0.0 { bps / 10_000.0 } else { 0.0 }
    };
    let mut pool = Average::default();
    for (t, obs) in days.iter().enumerate() {
        pool.push(obs.members.len() as f64);
        exposure.observe(ctx, obs, sample.first, t, None);
        workspace.rank(obs, ctx.mode(), obs.members.len());
        for (h, [top5, top10]) in HORIZONS.into_iter().zip(&mut heads) {
            if is_rebalance(sample, t, h) {
                workspace.rebalance(
                    sample,
                    obs,
                    t,
                    h,
                    fee_rate,
                    [(top5, HeadSize::Top5), (top10, HeadSize::Top10)],
                );
            }
        }
        if let Some((spec, head)) = custom_head.as_mut()
            && is_rebalance(sample, t, spec.horizon)
        {
            workspace.rebalance(
                sample,
                obs,
                t,
                spec.horizon,
                fee_rate,
                [(head, HeadSize::Custom(spec.head_quantile))],
            );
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
    fn screened_prefix_matches_full_rank_with_ties_and_sparse_members() {
        let width = 8193;
        let mut workspace = HeadWorkspace::new(width);
        let date = qsuite_core::TradeDate::from_ymd(2024, 1, 2).unwrap();
        for signal in [
            vec![1.; width],
            (0..width).map(|i| [-0., 0.][(i / 2) % 2]).collect(),
            (0..width).map(|i| ((i * 997) % 73) as f64).collect(),
        ] {
            for n in [0, 1, 2, 19, 20, 21, 40, 41, 4096] {
                let obs = Observation {
                    date,
                    members: (0..n).rev().map(|i| 2 * i + 1).collect(),
                    signal: &signal,
                    groups: &[],
                    circ_cap: None,
                };
                let mut full = obs.members.clone();
                full.sort_unstable_by(|&a, &b| signal[b].total_cmp(&signal[a]).then(a.cmp(&b)));
                workspace.rank(&obs, NeutralizeMode::None, HeadSize::Top5.count(n));
                assert_eq!(workspace.sorted, full[..n.div_ceil(20)]);
            }
        }
    }

    #[test]
    fn dynamic_annualization_periods_match_market_and_interval() {
        use qsuite_core::{BarInterval, MarketDomain};
        assert_eq!(
            annualization_periods(MarketDomain::CnA, BarInterval::D1).to_bits(),
            242.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods(MarketDomain::Crypto, BarInterval::D1).to_bits(),
            365.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods(MarketDomain::Crypto, BarInterval::H4).to_bits(),
            2_190.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods(MarketDomain::Crypto, BarInterval::H1).to_bits(),
            8_760.0_f64.to_bits()
        );
        assert_eq!(
            annualization_periods(MarketDomain::Crypto, BarInterval::M15).to_bits(),
            35_040.0_f64.to_bits()
        );
    }

    #[test]
    fn custom_head_eval_populates_ann_excess_ir_and_turnover() {
        let mut head = Head::default();
        let returns = [0.02, 0.01, -0.01, 0.0];
        head.rebalance(&[0, 1], &returns, 0.0, true, 0.0);
        head.rebalance(&[0, 2], &returns, 0.0, true, 0.0);
        head.rebalance(&[0, 1], &returns, 0.0, true, 0.0);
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

    #[test]
    fn head_rebalance_fee_matches_analytical_build_and_turnover_costs() {
        let returns = [0.02, 0.01, -0.01, 0.0];
        let bench = 0.005;
        let r = 15.0 / 10_000.0;

        let mut gross = Head::default();
        let mut net = Head::default();
        let mut neg_zero = Head::default();

        // Period 0 (initial build {0,1}): single-sided fee = 1 * r.
        // Period 1 (50% overlap {0,2}, drift=false): one-sided u = 0.5 -> fee = 2 * 0.5 * r = r.
        // Period 2 (100% swap {1,3}, drift=false): one-sided u = 1.0 -> fee = 2 * 1.0 * r = 2 * r.
        // Period 3 (0% turnover {1,3}, drift=false): one-sided u = 0.0 -> fee = 0.0.
        let steps: [&[usize]; 4] = [&[0, 1], &[0, 2], &[1, 3], &[1, 3]];
        for sel in steps {
            gross.rebalance(sel, &returns, bench, false, 0.0);
            neg_zero.rebalance(sel, &returns, bench, false, 0.0);
            net.rebalance(sel, &returns, bench, false, r);
        }
        assert!(
            gross
                .returns
                .iter()
                .map(|v| v.to_bits())
                .eq(neg_zero.returns.iter().map(|v| v.to_bits()))
        );
        let expected_drags = [r, r, 2.0 * r, 0.0];
        for ((g, n), drag) in gross.returns.iter().zip(&net.returns).zip(expected_drags) {
            assert!(
                ((g - drag) - n).abs() < 1e-12,
                "gross={g} net={n} drag={drag}"
            );
        }
        let (g_ann, g_ir, g_to) = gross.finish(1, 242.0);
        let (n_ann, n_ir, n_to) = net.finish(1, 242.0);
        assert_eq!(g_to.unwrap().to_bits(), n_to.unwrap().to_bits());
        assert!(n_ann.unwrap() < g_ann.unwrap());
        assert!(n_ir.unwrap() < g_ir.unwrap());
    }
}
