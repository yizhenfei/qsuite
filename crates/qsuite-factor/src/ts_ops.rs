#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::Op;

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
    if n < (3 * d).div_ceil(5) || (matches!(op, TsStd | TsCorr) && n < 3) {
        return f64::NAN;
    }
    match op {
        TsMax => samples.map(|(_, a, _)| a).fold(f64::NEG_INFINITY, f64::max),
        TsMin => samples.map(|(_, a, _)| a).fold(f64::INFINITY, f64::min),
        TsRank => {
            if n == 1 {
                return 0.5;
            }
            let less = samples.clone().filter(|&(_, a, _)| a < today).count();
            let equal = samples.filter(|&(_, a, _)| a == today).count();
            (less as f64 + 0.5 * (equal - 1) as f64) / (n - 1) as f64
        }
        TsDecayLinear => {
            let (sum, weights) = samples.fold((0.0, 0.0), |(sum, weights), (k, a, _)| {
                let w = (k - start + 1) as f64;
                (sum + w * a, weights + w)
            });
            sum / weights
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

#[cfg(test)]
mod tests {
    use super::*;
    use Op::*;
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
    fn constant_windows() {
        let run = |op, d| rolling(op, 4, d, |_| 0.1, |_| 1.);
        assert_eq!(run(TsRank, 5), 0.5);
        assert_eq!(run(TsRank, 1), 0.5);
        assert_eq!(run(TsStd, 5), 0.);
        assert!(run(TsStd, 2).is_nan());
        assert!(run(TsCorr, 5).is_nan());
    }
}
