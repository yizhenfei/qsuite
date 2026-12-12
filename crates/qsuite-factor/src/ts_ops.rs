#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{BoolVal, Op};

pub(crate) fn sma_panel<'a>(
    input: impl Fn(usize) -> &'a [f64],
    width: usize,
    n: usize,
    m: usize,
    out: &mut [f64],
) {
    if width == 0 || out.is_empty() {
        return;
    }
    let rows = out.len() / width;
    let alpha = m as f64 / n as f64;
    let mut state = vec![f64::NAN; width];
    for t in 0..rows {
        let base = t * width;
        let row = input(t);
        for i in 0..width {
            let v = row[i];
            if !v.is_finite() {
                out[base + i] = f64::NAN;
            } else if m == n || !state[i].is_finite() {
                state[i] = v;
                out[base + i] = v;
            } else {
                let next = state[i] + alpha * (v - state[i]);
                state[i] = next;
                out[base + i] = next;
            }
        }
    }
}

pub(crate) fn rolling(
    op: Op,
    t: usize,
    d: usize,
    x: impl Fn(usize) -> f64,
    y: impl Fn(usize) -> f64,
) -> f64 {
    use Op::*;
    let today = x(t);
    if today.is_nan() {
        return f64::NAN;
    }
    if matches!(op, TsDelay | TsDelta | TsRet) {
        let Some(past) = t.checked_sub(d).map(&x) else {
            return f64::NAN;
        };
        return match op {
            TsDelay => past,
            TsDelta => today - past,
            TsRet if past > 0.0 => today / past - 1.0,
            _ => f64::NAN,
        };
    }
    if t + 1 < d || !today.is_finite() || (op == TsCorr && !y(t).is_finite()) {
        return f64::NAN;
    }
    let start = t + 1 - d;
    let samples = (start..=t).filter_map(|k| {
        let a = x(k);
        let b = if op == TsCorr { y(k) } else { 0.0 };
        (a.is_finite() && b.is_finite()).then_some((k, a, b))
    });
    let n = samples.clone().count();
    if n < (3 * d).div_ceil(5) || (matches!(op, TsStd | TsCorr) && n < 2) {
        return f64::NAN;
    }
    match op {
        TsMax => samples.map(|(_, a, _)| a).fold(f64::NEG_INFINITY, f64::max),
        TsMin => samples.map(|(_, a, _)| a).fold(f64::INFINITY, f64::min),
        TsArgMax | TsArgMin => {
            let (best_k, _) = samples
                .map(|(k, a, _)| (k, a))
                .reduce(|best, candidate| {
                    if (op == TsArgMax && candidate.1 > best.1)
                        || (op == TsArgMin && candidate.1 < best.1)
                    {
                        candidate
                    } else {
                        best
                    }
                })
                .unwrap();
            (best_k - start + 1) as f64
        }
        TsProduct => {
            let product = samples.map(|(_, a, _)| a).product::<f64>();
            if product.is_finite() {
                product
            } else {
                f64::NAN
            }
        }
        TsRank => {
            if n == 1 {
                return 0.5;
            }
            let less = samples.clone().filter(|&(_, a, _)| a < today).count();
            let equal = samples.filter(|&(_, a, _)| a == today).count();
            (less as f64 + 0.5 * (equal - 1) as f64) / (n - 1) as f64
        }
        TsDecayLinear | TsWma => {
            let (sum, weights) = samples.fold((0.0, 0.0), |(sum, weights), (k, a, _)| {
                let w = if op == TsWma {
                    0.9_f64.powi((t - k) as i32)
                } else {
                    (k - start + 1) as f64
                };
                (sum + w * a, weights + w)
            });
            sum / weights
        }
        TsSumacMax | TsSumacMin => {
            let prefixes = samples.scan(0.0, |sum, (_, a, _)| {
                *sum += a;
                Some(*sum)
            });
            if op == TsSumacMax {
                prefixes.fold(f64::NEG_INFINITY, f64::max)
            } else {
                prefixes.fold(f64::INFINITY, f64::min)
            }
        }
        TsMean | TsStd | TsCorr => {
            // Center on an observed sample before summing to preserve constant series.
            let (_, base_x, base_y) = samples.clone().next().unwrap();
            let (sx, sy) = samples.clone().fold((0.0, 0.0), |(sx, sy), (_, a, b)| {
                (sx + (a - base_x), sy + (b - base_y))
            });
            let (mx, my) = (sx / n as f64, sy / n as f64);
            if op == TsMean {
                return base_x + mx;
            }
            let (xx, yy, xy) = samples.fold((0.0, 0.0, 0.0), |(xx, yy, xy), (_, a, b)| {
                let (a, b) = (a - base_x - mx, b - base_y - my);
                (xx + a * a, yy + b * b, xy + a * b)
            });
            let df = (n - 1) as f64;
            if op == TsStd {
                return (xx / df).sqrt();
            }
            if xx / df <= 1e-24 || yy / df <= 1e-24 {
                return f64::NAN;
            }
            (xy / xx.sqrt() / yy.sqrt()).clamp(-1.0, 1.0)
        }
        _ => unreachable!(),
    }
}

pub(crate) fn regbeta_if(
    t: usize,
    d: usize,
    y: impl Fn(usize) -> f64,
    x: impl Fn(usize) -> f64,
    cond: impl Fn(usize) -> BoolVal,
) -> f64 {
    if t + 1 < d || !y(t).is_finite() {
        return f64::NAN;
    }
    let samples = (t + 1 - d..=t).filter_map(|k| {
        if cond(k) != BoolVal::True {
            return None;
        }
        let (xk, yk) = (x(k), y(k));
        (xk.is_finite() && yk.is_finite()).then_some((xk, yk))
    });
    let Some((base_x, base_y)) = samples.clone().next() else {
        return f64::NAN;
    };
    let (n, sx, sy) = samples
        .clone()
        .fold((0, 0.0, 0.0), |(n, sx, sy), (xk, yk)| {
            (n + 1, sx + (xk - base_x), sy + (yk - base_y))
        });
    if n < 2 {
        return f64::NAN;
    }
    let (mx, my) = (sx / n as f64, sy / n as f64);
    let (sxx, sxy) = samples.fold((0.0, 0.0), |(sxx, sxy), (xk, yk)| {
        let (dx, dy) = (xk - base_x - mx, yk - base_y - my);
        (sxx + dx * dx, sxy + dx * dy)
    });
    let beta = sxy / sxx;
    if sxx <= 1e-24 || !beta.is_finite() {
        f64::NAN
    } else {
        beta
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Op::*;

    #[test]
    fn sma_resumes_after_gaps_with_independent_column_state() {
        let x = [
            f64::NAN,
            100.,
            2.,
            200.,
            6.,
            f64::NAN,
            f64::NAN,
            75.,
            8.,
            100.,
        ];
        let mut out = [0.; 10];
        sma_panel(|t| &x[t * 2..], 2, 2, 1, &mut out);
        let expected = [
            f64::NAN,
            100.,
            2.,
            150.,
            4.,
            f64::NAN,
            f64::NAN,
            112.5,
            6.,
            106.25,
        ];
        for (actual, expected) in out.into_iter().zip(expected) {
            if expected.is_nan() {
                assert!(actual.is_nan());
            } else {
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn sma_preserves_constants_and_full_weight_samples_exactly() {
        let constant = [0.1; 4];
        let mut out = [0.; 4];
        sma_panel(|t| &constant[t..], 1, 3, 1, &mut out);
        assert_eq!(out, constant);

        let x = [1e20, 1., -1e20, 2.];
        sma_panel(|t| &x[t..], 1, 5, 5, &mut out);
        assert_eq!(out, x);
    }

    #[test]
    fn rolling_gaps_and_full_window() {
        let x = [1., f64::NAN, 3., f64::NAN, 5., 6.];
        let value = |op, t, d| rolling(op, t, d, |i| x[i], |i| 2. * x[i]);
        for op in [
            TsDelay,
            TsDelta,
            TsRet,
            TsMean,
            TsStd,
            TsRank,
            TsMax,
            TsMin,
            TsDecayLinear,
            TsCorr,
            TsArgMax,
            TsArgMin,
            TsProduct,
        ] {
            assert!(value(op, 3, 3).is_nan());
        }
        assert!(value(TsMean, 2, 5).is_nan());
        assert!(value(TsMean, 2, 2).is_nan());
        assert_eq!(value(TsMean, 4, 5), 3.);
        assert_eq!(value(TsStd, 4, 5), 2.);
        assert_eq!(value(TsRank, 4, 5), 1.);
        assert_eq!(value(TsMax, 4, 5), 5.);
        assert_eq!(value(TsMin, 4, 5), 1.);
        assert_eq!(value(TsDecayLinear, 4, 5), 35. / 9.);
        assert!((value(TsCorr, 4, 5) - 1.).abs() < 1e-12);
        assert_eq!(value(TsDelay, 4, 2), 3.);
        assert_eq!(value(TsDelta, 4, 2), 2.);
        assert_eq!(value(TsRet, 4, 2), 5. / 3. - 1.);
    }
    #[test]
    fn weighted_mean_uses_geometric_lag_weights_and_skips_gaps() {
        let x = [4., -2., 10., f64::NAN, 5., f64::INFINITY, 3.];
        let run = |t, d| rolling(TsWma, t, d, |i| x[i], |_| 0.);
        let full = (4. * 0.81 - 2. * 0.9 + 10.) / (0.81 + 0.9 + 1.);
        let gapped = (-2. * 0.729 + 10. * 0.81 + 5.) / (0.729 + 0.81 + 1.);
        assert!((run(2, 3) - full).abs() < 1e-12);
        assert!((run(4, 4) - gapped).abs() < 1e-12);
        assert_eq!(run(0, 1), 4.);
        assert!(run(1, 3).is_nan());
        assert!(run(3, 3).is_nan());
        assert!(run(5, 3).is_nan());
        assert!(run(6, 4).is_nan());
    }

    #[test]
    fn cumulative_extrema_use_nonempty_prefixes_and_skip_gaps() {
        let x = [-4., 7., -9., 2., f64::NAN, -3., f64::INFINITY, 1.];
        for (op, full, gapped) in [(TsSumacMax, 3., 7.), (TsSumacMin, -6., -3.)] {
            let run = |t, d| rolling(op, t, d, |i| x[i], |_| 0.);
            assert_eq!(run(3, 4), full);
            assert_eq!(run(5, 5), gapped);
            assert_eq!(run(0, 1), -4.);
            assert!(run(2, 4).is_nan());
            assert!(run(4, 4).is_nan());
            assert!(run(6, 4).is_nan());
            assert!(run(7, 4).is_nan());
        }
        assert_eq!(rolling(TsSumacMax, 1, 2, |i| [-4., -2.][i], |_| 0.), -4.);
        assert_eq!(rolling(TsSumacMin, 1, 2, |i| [4., 2.][i], |_| 0.), 4.);
    }

    #[test]
    fn constant_windows() {
        let run = |op, d| rolling(op, 4, d, |_| 0.1, |_| 1.);
        assert_eq!(run(TsRank, 5), 0.5);
        assert_eq!(run(TsRank, 1), 0.5);
        assert_eq!(run(TsStd, 5), 0.);
        assert_eq!(run(TsStd, 2), 0.);
        assert!(run(TsCorr, 2).is_nan());
        assert!(run(TsCorr, 5).is_nan());
    }

    #[test]
    fn rolling_arg_extrema_keep_earliest_ties_and_window_positions() {
        let x = [100., -5., 8., f64::NAN, -5., 8., 3.];
        let run = |op, t, d| rolling(op, t, d, |i| x[i], |_| 0.);
        assert_eq!(run(TsArgMax, 6, 6), 2.);
        assert_eq!(run(TsArgMin, 6, 6), 1.);
        assert_eq!(run(TsArgMax, 6, 2), 1.);
        assert_eq!(run(TsArgMin, 6, 2), 2.);
        assert!(run(TsArgMax, 2, 4).is_nan());
        assert!(run(TsArgMin, 4, 2).is_nan());
    }

    #[test]
    fn rolling_product_skips_gaps_and_rejects_overflow() {
        let x = [2., f64::NAN, -3., f64::INFINITY, 4., 0.];
        let run = |t, d| rolling(TsProduct, t, d, |i| x[i], |_| 0.);
        assert_eq!(run(4, 5), -24.);
        assert!(run(4, 4).is_nan());
        assert!(run(3, 4).is_nan());
        assert_eq!(run(5, 2), 0.);
        let large = [f64::MAX, 2.];
        assert!(rolling(TsProduct, 1, 2, |i| large[i], |_| 0.).is_nan());
    }

    #[test]
    fn std_and_corr_with_two_samples() {
        let x = [1., 3.];
        let y = [5., 2.];
        let run = |op, d| rolling(op, 1, d, |i| x[i], |i| y[i]);
        assert!((run(TsStd, 2) - 2_f64.sqrt()).abs() < 1e-12);
        assert!((run(TsCorr, 2) + 1.).abs() < 1e-12);
        assert!(run(TsStd, 1).is_nan());
        assert!(run(TsCorr, 1).is_nan());
    }
}
