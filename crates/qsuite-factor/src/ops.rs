#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{BoolVal, Op, ValueType};
use std::collections::HashMap;

pub(crate) fn rescale_adjusted(value: f64, factor: f64, value_type: ValueType) -> f64 {
    match value_type {
        ValueType::AdjPrice => value / factor,
        ValueType::AdjVolume => value * factor,
        _ => unreachable!(),
    }
}

pub(crate) fn numeric(op: Op, x: f64, y: f64, z: f64) -> f64 {
    use Op::*;
    if x.is_nan() || y.is_nan() || z.is_nan() {
        return f64::NAN;
    }
    match op {
        Pos => x,
        Neg => -x,
        Abs => x.abs(),
        Add => x + y,
        Sub => x - y,
        Mul => x * y,
        SafeDiv if y.abs() > 1e-12 => x / y,
        Min => x.min(y),
        Max => x.max(y),
        Clip if y <= z => x.clamp(y, z),
        Sign if x == 0.0 => 0.0,
        Sign => x.signum(),
        Log1p if x > -1.0 => x.ln_1p(),
        Sqrt if x >= 0.0 => x.sqrt(),
        Power if x == 0.0 && y > 0.0 => 0.0,
        Power if x != 0.0 => x.signum() * x.abs().powf(y),
        _ => f64::NAN,
    }
}
pub(crate) fn compare(op: Op, x: f64, y: f64) -> BoolVal {
    if x.is_nan() || y.is_nan() {
        return BoolVal::Missing;
    }
    match op {
        Op::Gt => x > y,
        Op::Ge => x >= y,
        Op::Lt => x < y,
        Op::Le => x <= y,
        _ => unreachable!(),
    }
    .into()
}
pub(crate) fn logic(op: Op, x: BoolVal, y: BoolVal) -> BoolVal {
    use BoolVal::*;
    if x == Missing || y == Missing {
        return Missing;
    }
    match op {
        Op::Not => x == False,
        Op::And => x == True && y == True,
        Op::Or => x == True || y == True,
        _ => unreachable!(),
    }
    .into()
}

fn median(sorted: &[f64]) -> f64 {
    let n = sorted.len();
    sorted[(n - 1) / 2].midpoint(sorted[n / 2])
}
pub(crate) fn cross(op: Op, input: &[f64], mask: &[bool], out: &mut [f64]) {
    out.fill(f64::NAN);
    let mut valid: Vec<_> = (0..out.len())
        .filter(|&i| mask[i] && input[i].is_finite())
        .collect();
    let n = valid.len();
    if n < 2 {
        if op == Op::CsZscore && n == 1 {
            out[valid[0]] = 0.0;
        }
        return;
    }
    match op {
        Op::CsRank => {
            valid.sort_unstable_by(|&i, &j| input[i].total_cmp(&input[j]));
            let mut start = 0;
            while start < n {
                let mut end = start + 1;
                while end < n && input[valid[end]] == input[valid[start]] {
                    end += 1;
                }
                let rank = (start as f64).midpoint((end - 1) as f64) / (n - 1) as f64;
                for &i in &valid[start..end] {
                    out[i] = rank;
                }
                start = end;
            }
        }
        Op::CsScale => {
            let denom = valid.iter().map(|&i| input[i].abs()).sum::<f64>();
            if denom > 1e-24 {
                for i in valid {
                    out[i] = input[i] / denom;
                }
            }
        }
        Op::CsZscore => {
            let mut values: Vec<_> = valid.iter().map(|&i| input[i]).collect();
            values.sort_unstable_by(f64::total_cmp);
            let med = median(&values);
            for x in &mut values {
                *x = (*x - med).abs();
            }
            values.sort_unstable_by(f64::total_cmp);
            let radius = 3.0 * 1.4826 * median(&values);
            for &i in &valid {
                out[i] = input[i].clamp(med - radius, med + radius);
            }
            let mean = valid.iter().map(|&i| out[i]).sum::<f64>() / n as f64;
            let std = (valid.iter().map(|&i| (out[i] - mean).powi(2)).sum::<f64>()
                / (n - 1) as f64)
                .sqrt();
            for i in valid {
                out[i] = if std <= 1e-12 {
                    0.0
                } else {
                    (out[i] - mean) / std
                };
            }
        }
        _ => unreachable!(),
    }
}

pub(crate) fn cross_grouped_demean(
    input: &[f64],
    mask: &[bool],
    groups: &[Option<u32>],
    out: &mut [f64],
) {
    out.fill(f64::NAN);
    let valid = (0..out.len()).filter_map(|i| {
        if mask[i]
            && input[i].is_finite()
            && let Some(g) = groups[i]
        {
            Some((i, g))
        } else {
            None
        }
    });
    let mut totals = HashMap::<u32, (f64, usize)>::new();
    for (i, g) in valid.clone() {
        let (sum, count) = totals.entry(g).or_default();
        *sum += input[i];
        *count += 1;
    }
    for (i, g) in valid {
        let (sum, count) = totals[&g];
        out[i] = if count < 2 {
            0.0
        } else {
            input[i] - sum / count as f64
        };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub(crate) fn assert_forward_return(actual: f64, t: usize, raw: &[i32], factor: &[f64]) {
        let forward: Vec<_> = (0..=t)
            .map(|k| f64::from(raw[k]) * factor[k] / factor[t])
            .collect();
        assert!((actual - (forward[t] / forward[t - 1] - 1.0)).abs() <= 1e-12);
    }
    #[test]
    fn domains_missing_and_boolean_logic() {
        use BoolVal::*;
        use Op::*;
        for (op, x, y) in [
            (SafeDiv, 1., 1e-12),
            (Log1p, -1., 0.),
            (Sqrt, -0.1, 0.),
            (Power, 0., 0.),
            (Min, 1., f64::NAN),
            (Max, f64::NAN, 1.),
        ] {
            assert!(numeric(op, x, y, 0.).is_nan());
        }
        assert_eq!(numeric(Power, -2., 2., 0.), -4.);
        assert_eq!(numeric(Sign, -0., 0., 0.).to_bits(), 0);
        assert_eq!(compare(Gt, f64::NAN, 0.), Missing);
        assert_eq!(logic(Or, True, Missing), Missing);
        assert_eq!(logic(And, Missing, False), Missing);
        assert_eq!(logic(Not, Missing, False), Missing);
    }
    #[test]
    fn cross_section_statistics() {
        let input = [1., 2., 2., 4., 1000., -99., f64::NAN];
        let mask = [true, true, true, true, true, false, true];
        let mut out = [0.; 7];
        cross(Op::CsRank, &input, &mask, &mut out);
        assert_eq!(out[..5], [0., 0.375, 0.375, 0.75, 1.]);
        assert!(out[5].is_nan() && out[6].is_nan());
        cross(Op::CsZscore, &input, &mask, &mut out);
        let clipped = [1., 2., 2., 4., 2. + 3. * 1.4826];
        let mean = clipped.iter().sum::<f64>() / 5.;
        let std = (clipped.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / 4.).sqrt();
        for i in 0..5 {
            assert!((out[i] - (clipped[i] - mean) / std).abs() < 1e-12);
        }
        cross(Op::CsScale, &input, &mask, &mut out);
        assert_eq!(out[4], 1000. / 1009.);
        cross(
            Op::CsZscore,
            &input,
            &[true, false, false, false, false, false, false],
            &mut out,
        );
        assert_eq!(out[0], 0.);
        assert!(out[1..].iter().all(|x| x.is_nan()));
    }
}
