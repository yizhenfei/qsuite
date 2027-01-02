#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use qsuite_factor::{RankSorter, stats};

pub fn zscore(values: &mut [(usize, f64)]) {
    zscore_with_sigma(values, 3.0);
}

pub fn zscore_with_sigma(values: &mut [(usize, f64)], clip_sigma: f64) {
    if values.is_empty() {
        return;
    }
    let raw: Vec<f64> = values.iter().map(|&(_, x)| x).collect();
    let mut scratch = Vec::with_capacity(raw.len());
    if let Some(params) = stats::fit_zscore_with_sigma(&raw, clip_sigma, &mut scratch) {
        for (_, v) in values {
            *v = params.apply(*v);
        }
    }
}

pub fn standardize(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    let (scale, mean, std) = stats::standardize_moments(values.iter().map(|&(_, x)| x));
    for (_, v) in values {
        *v = stats::apply_standardize(*v, scale, mean, std);
    }
}

/// Fit the transform on today's reference population and apply it to all rows.
pub fn preprocess_section(
    values: &mut [(usize, f64)],
    mode: crate::FeaturePreprocess,
    within: Option<&dyn Fn(usize) -> bool>,
) {
    preprocess_section_with_sigma(values, mode, None, within);
}

/// Fit the transform on today's reference population and apply it to all rows,
/// using `winsor_clip_sigma` (default `3.0`) for `CsZscore`.
pub fn preprocess_section_with_sigma(
    values: &mut [(usize, f64)],
    mode: crate::FeaturePreprocess,
    winsor_clip_sigma: Option<f64>,
    within: Option<&dyn Fn(usize) -> bool>,
) {
    use crate::FeaturePreprocess::*;
    if mode == None {
        return;
    }
    let clip_sigma = winsor_clip_sigma.unwrap_or(3.0);
    let Some(keep) = within else {
        match mode {
            CsRank => rank(values),
            CsZscore => zscore_with_sigma(values, clip_sigma),
            None => {}
            TsZscore => unreachable!("cross-sectional preprocess does not support TsZscore"),
        }
        return;
    };
    let ref_vals: Vec<f64> = values
        .iter()
        .filter_map(|&(i, x)| keep(i).then_some(x))
        .collect();
    if ref_vals.is_empty() {
        for (_, x) in values {
            *x = f64::NAN;
        }
        return;
    }
    if mode == CsZscore {
        let mut scratch = Vec::with_capacity(ref_vals.len());
        if let Some(params) = stats::fit_zscore_with_sigma(&ref_vals, clip_sigma, &mut scratch) {
            for (_, x) in values {
                *x = params.apply(*x);
            }
        }
    } else {
        let mut sorter = RankSorter::default();
        let mut order: Vec<usize> = (0..ref_vals.len()).collect();
        sorter.sort(&ref_vals, &mut order);
        let sorted_ref: Vec<f64> = order.into_iter().map(|i| ref_vals[i]).collect();
        for (_, x) in values {
            *x = stats::rank_empirical_unit(&sorted_ref, *x) - 0.5;
        }
    }
}

pub fn rank(values: &mut [(usize, f64)]) {
    if values.len() < 2 {
        for (_, value) in values {
            *value = 0.0;
        }
        return;
    }
    let raw: Vec<f64> = values.iter().map(|&(_, x)| x).collect();
    let mut sorter = RankSorter::default();
    let mut order = Vec::with_capacity(raw.len());
    stats::rank_values_with_sorter(&mut sorter, &raw, &mut order, |pos, unit_rank| {
        values[pos].1 = unit_rank - 0.5;
    });
}

const EPSILON: f64 = 1e-12;

fn median(len: usize, value_at: impl Fn(usize) -> f64) -> f64 {
    let mid = len / 2;
    if len % 2 == 1 {
        value_at(mid)
    } else {
        (value_at(mid - 1) + value_at(mid)) * 0.5
    }
}

/// Strictly causal rolling MAD-winsorized Z-score along a single time-series column.
/// At index `t`, uses only finite values in `[t + 1 - window ..= t]`.
pub fn ts_zscore_column(series: &[f64], window: usize) -> Vec<f64> {
    let w = window.max(2);
    let min_valid = ts_min_valid(w);
    let mut out = vec![f64::NAN; series.len()];
    let mut buf = Vec::with_capacity(w);
    let mut devs = Vec::with_capacity(w);
    for (t, &x) in series.iter().enumerate() {
        if !x.is_finite() {
            continue;
        }
        let start = (t + 1).saturating_sub(w);
        buf.clear();
        for &v in &series[start..=t] {
            if v.is_finite() {
                buf.push(v);
            }
        }
        if buf.len() < min_valid {
            continue;
        }
        out[t] = finish_ts_zscore(x, &mut buf, &mut devs);
    }
    out
}

pub(crate) fn ts_min_valid(w: usize) -> usize {
    (w / 4).max(10).min(w).max(2)
}

/// Shared by the full series and the bounded projected series. Both collect
/// finite observations in chronological order before evaluating the same MAD.
pub(crate) fn finish_ts_zscore(x: f64, buf: &mut [f64], devs: &mut Vec<f64>) -> f64 {
    buf.sort_unstable_by(f64::total_cmp);
    let center = median(buf.len(), |i| buf[i]);
    devs.clear();
    devs.extend(buf.iter().map(|&v| (v - center).abs()));
    devs.sort_unstable_by(f64::total_cmp);
    let mad = median(devs.len(), |i| devs[i]);
    let radius = 3.0 * 1.4826 * mad;
    let (lo, hi) = if mad > EPSILON {
        (center - radius, center + radius)
    } else {
        (f64::NEG_INFINITY, f64::INFINITY)
    };
    let n = buf.len() as f64;
    let mean = buf.iter().map(|&v| v.clamp(lo, hi)).sum::<f64>() / n;
    let var = buf
        .iter()
        .map(|&v| {
            let d = v.clamp(lo, hi) - mean;
            d * d
        })
        .sum::<f64>()
        / (n - 1.0);
    let std = var.sqrt();
    if std <= EPSILON {
        0.0
    } else {
        (x.clamp(lo, hi) - mean) / std
    }
}

/// Strictly causal EWMA-volatility-scaled forward return label with `Delay = 1 Bar`.
/// `y[t] = clip((P[t + 1 + H] / P[t + 1] - 1) / (max(sigma_t, 1e-5) * sqrt(H)), -5, 5)`,
/// where `sigma_t` uses only single-step returns up to and including bar `t`.
pub fn vol_scaled_forward_labels(
    prices: &[f64],
    cols: usize,
    horizon: usize,
    halflife_bars: usize,
) -> Vec<f64> {
    let h = horizon.max(1);
    let cols = cols.max(1);
    let rows = prices.len() / cols;
    let mut labels = vec![f64::NAN; rows * cols];
    let alpha = 1.0 - 2.0_f64.powf(-1.0 / halflife_bars.max(1) as f64);
    let sqrt_h = (h as f64).sqrt();
    let sigma_floor = 1e-5_f64;

    for col in 0..cols {
        let mut ewma_var: Option<f64> = None;
        for t in 0..rows {
            if t > 0 {
                let p_prev = prices[(t - 1) * cols + col];
                let p_curr = prices[t * cols + col];
                if p_prev.is_finite() && p_curr.is_finite() && p_prev > 0.0 {
                    let r_step = p_curr / p_prev - 1.0;
                    if r_step.is_finite() {
                        let r2 = r_step * r_step;
                        ewma_var = Some(match ewma_var {
                            Some(prev) => (1.0 - alpha) * prev + alpha * r2,
                            None => r2,
                        });
                    }
                }
            }
            if t + 1 + h >= rows {
                continue;
            }
            let p_entry = prices[(t + 1) * cols + col];
            let p_exit = prices[(t + 1 + h) * cols + col];
            if p_entry.is_finite() && p_entry > 0.0 && p_exit.is_finite() && p_exit > 0.0 {
                let r_h = p_exit / p_entry - 1.0;
                let sigma = ewma_var.map_or(sigma_floor, |v| v.sqrt().max(sigma_floor));
                let scaled = r_h / (sigma * sqrt_h);
                if scaled.is_finite() {
                    labels[t * cols + col] = scaled.clamp(-5.0, 5.0);
                }
            }
        }
    }
    labels
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_factor::stats::STAT_EPSILON;

    #[test]
    fn zscore_clips_mad_and_standardizes() {
        let raw = [1.0, 2.0, 3.0, 4.0, 100.0];
        let clipped = [1.0, 2.0, 3.0, 4.0, 3.0 + 3.0 * 1.4826];
        let mut values: Vec<_> = raw.into_iter().enumerate().collect();
        zscore(&mut values);
        let mean = clipped.iter().sum::<f64>() / 5.0;
        let variance = clipped.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / 5.0;
        for (idx, value) in &values {
            assert!((value - (clipped[*idx] - mean) / variance.sqrt()).abs() < STAT_EPSILON);
        }
        assert!(values.iter().map(|x| x.1).sum::<f64>().abs() < STAT_EPSILON);
        assert!((values.iter().map(|x| x.1.powi(2)).sum::<f64>() / 5.0 - 1.0).abs() < STAT_EPSILON);
        let mut constant = [(0, 5.0), (1, 5.0)];
        zscore(&mut constant);
        assert_eq!(constant, [(0, 0.0), (1, 0.0)]);
    }

    #[test]
    fn zscore_matches_zero_mad_and_singleton_contract() {
        let mut zero_mad = [(0, 1.0), (1, 1.0), (2, 1.0), (3, 10.0)];
        zscore(&mut zero_mad);
        let expected_last = 3.0_f64.sqrt();
        assert!((zero_mad[3].1 - expected_last).abs() < STAT_EPSILON);
        let mut singleton = [(0, 9.0)];
        zscore(&mut singleton);
        assert_eq!(singleton, [(0, 0.0)]);
    }

    #[test]
    fn rank_is_bounded_and_averages_ties() {
        let mut values = [(0, 7.0), (1, 4.0), (2, 1.0), (3, 4.0), (4, 6.0)];
        rank(&mut values);
        values.sort_unstable_by_key(|x| x.0);
        assert_eq!(
            values,
            [(0, 0.5), (1, -0.125), (2, -0.5), (3, -0.125), (4, 0.25)]
        );
        let mut signed_zero = [(0, -0.0), (1, 0.0), (2, 2.0)];
        rank(&mut signed_zero);
        assert_eq!(signed_zero, [(0, -0.25), (1, -0.25), (2, 0.5)]);
        let mut singleton = [(0, 3.0)];
        rank(&mut singleton);
        assert_eq!(singleton, [(0, 0.0)]);
    }

    #[test]
    fn filtered_reference_resists_outliers_in_both_prediction_scopes() {
        use crate::FeaturePreprocess::{CsRank, CsZscore};
        for mode in [CsZscore, CsRank] {
            let mut full = [(0, 1.), (1, 2.), (2, 2.), (3, 5.), (4, 1e12)];
            let mut expected = full[..4].to_vec();
            preprocess_section(&mut expected, mode, None);
            expected.sort_by_key(|v| v.0);
            preprocess_section(&mut full, mode, Some(&|i| i < 4));
            assert_eq!(&full[..4], &expected);
            assert!(full[4].1.is_finite());
            preprocess_section(&mut full, mode, Some(&|_| false));
            assert!(full.iter().all(|x| x.1.is_nan()));
        }
    }

    #[test]
    fn ts_zscore_column_is_strictly_causal() {
        let mut s: Vec<f64> = (0..60)
            .map(|i| (i as f64 * 0.2).sin() + i as f64 * 0.05)
            .collect();
        s[5] = f64::NAN;
        let z1 = ts_zscore_column(&s, 20);
        // Mutating future bars > 35 must produce bit-identical outputs for all <= 35.
        for v in &mut s[36..] {
            *v = 9999.0;
        }
        let z2 = ts_zscore_column(&s, 20);
        for t in 0..=35 {
            assert_eq!(z1[t].to_bits(), z2[t].to_bits(), "leakage at t={t}");
        }
        assert!(z1[0].is_nan());
        assert!(z1[5].is_nan());
        assert!(z1[30].is_finite());
    }

    #[test]
    fn vol_scaled_forward_labels_is_causal_floored_and_clipped() {
        let mut prices: Vec<f64> = (0..40).map(|i| 100.0 + i as f64 * 0.5).collect();
        let l1 = vol_scaled_forward_labels(&prices, 1, 3, 10);
        // Mutating prices after t + 1 + H (for t=10 -> index 14) must not affect l[0..=10].
        prices[15] = 5000.0;
        let l2 = vol_scaled_forward_labels(&prices, 1, 3, 10);
        for t in 0..=10 {
            assert_eq!(l1[t].to_bits(), l2[t].to_bits(), "leakage at t={t}");
        }
        // Extreme jump clips to +5.0.
        assert_eq!(l2[11], 5.0);
        // Constant prices use sigma_floor=1e-5 -> small move saturates cleanly without NaN/Inf.
        let mut flat = vec![100.0; 10];
        flat[6] = 100.1;
        let lf = vol_scaled_forward_labels(&flat, 1, 2, 5);
        assert!(lf[3].is_finite() && lf[3] == 5.0);
        // Tail without full horizon stays NaN.
        assert!(lf[9].is_nan() && lf[8].is_nan() && lf[7].is_nan());
    }
}
