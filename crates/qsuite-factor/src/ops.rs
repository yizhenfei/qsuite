#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{BoolVal, MISSING_GROUP, Op, ValueType};

pub(crate) fn rescale_adjusted(value: f64, factor: f64, value_type: ValueType) -> f64 {
    match value_type {
        ValueType::AdjPrice => value / factor,
        ValueType::AdjVolume => value * factor,
        _ => unreachable!(),
    }
}

#[inline]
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

fn median(values: &mut [f64]) -> f64 {
    let n = values.len();
    let (lower, mid, _) = values.select_nth_unstable_by(n / 2, f64::total_cmp);
    if n.is_multiple_of(2) {
        lower
            .iter()
            .max_by(|a, b| a.total_cmp(b))
            .unwrap()
            .midpoint(*mid)
    } else {
        mid.midpoint(*mid)
    }
}

#[derive(Default)]
pub(crate) struct CrossScratch {
    sorter: crate::RankSorter,
    valid: Vec<usize>,
    values: Vec<f64>,
    totals: Vec<(f64, usize)>,
}

impl CrossScratch {
    pub(crate) fn cross(&mut self, op: Op, input: &[f64], mask: &[bool], out: &mut [f64]) {
        debug_assert!(out.iter().all(|v| v.is_nan()));
        let Self { valid, values, .. } = self;
        if op == Op::CsRank {
            self.sorter
                .sort_masked(&input[..out.len()], &mask[..out.len()], valid);
        } else {
            valid.clear();
            valid.extend((0..out.len()).filter(|&i| mask[i] && input[i].is_finite()));
        }
        let n = valid.len();
        if n < 2 {
            if op == Op::CsZscore && n == 1 {
                out[valid[0]] = 0.0;
            }
            return;
        }
        match op {
            Op::CsRank => {
                let denominator = (n - 1) as f64;
                let mut start = 0;
                while start < n {
                    let i = valid[start];
                    if start + 1 == n || input[valid[start + 1]] != input[i] {
                        out[i] = start as f64 / denominator;
                        start += 1;
                        continue;
                    }
                    let mut end = start + 2;
                    while end < n && input[valid[end]] == input[i] {
                        end += 1;
                    }
                    let rank = (start as f64).midpoint((end - 1) as f64) / denominator;
                    for &i in &valid[start..end] {
                        out[i] = rank;
                    }
                    start = end;
                }
            }
            Op::CsScale => {
                let denom = valid.iter().map(|&i| input[i].abs()).sum::<f64>();
                if denom > 1e-24 {
                    for &i in valid.iter() {
                        out[i] = input[i] / denom;
                    }
                }
            }
            Op::CsZscore => {
                values.clear();
                values.extend(valid.iter().map(|&i| input[i]));
                let med = median(values);
                for x in values.iter_mut() {
                    *x = (*x - med).abs();
                }
                let radius = 3.0 * 1.4826 * median(values);
                for &i in valid.iter() {
                    out[i] = input[i].clamp(med - radius, med + radius);
                }
                let mean = valid.iter().map(|&i| out[i]).sum::<f64>() / n as f64;
                let std = (valid.iter().map(|&i| (out[i] - mean).powi(2)).sum::<f64>()
                    / (n - 1) as f64)
                    .sqrt();
                for &i in valid.iter() {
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

    pub(crate) fn grouped_demean(
        &mut self,
        input: &[f64],
        mask: &[bool],
        groups: &[u16],
        out: &mut [f64],
    ) {
        debug_assert!(out.iter().all(|v| v.is_nan()));
        let Self { valid, totals, .. } = self;
        totals.clear();
        valid.clear();
        for i in 0..out.len() {
            if !mask[i] || !input[i].is_finite() || groups[i] == MISSING_GROUP {
                continue;
            }
            let g = usize::from(groups[i]);
            if g >= totals.len() {
                totals.resize(g + 1, (0.0, 0));
            }
            let (sum, count) = &mut totals[g];
            *sum += input[i];
            *count += 1;
            valid.push(i);
        }
        for (sum, count) in totals.iter_mut() {
            if *count >= 2 {
                *sum /= *count as f64;
            }
        }
        for &i in valid.iter() {
            let (mean, count) = totals[usize::from(groups[i])];
            out[i] = if count < 2 { 0.0 } else { input[i] - mean };
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn cross(op: Op, input: &[f64], mask: &[bool], out: &mut [f64]) {
        out.fill(f64::NAN);
        CrossScratch::default().cross(op, input, mask, out);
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
    fn masked_rank_matches_sorted_ties_and_singletons_bit_for_bit() {
        let mut scratch = CrossScratch::default();
        for n in [0, 1, 2, 19, 255, 256, 257, 401, 5568, 8193] {
            let values: Vec<_> = (0..n)
                .map(|i| match i % 17 {
                    0 => -0.,
                    1 => 0.,
                    2 => f64::INFINITY,
                    3 => f64::NEG_INFINITY,
                    4 => f64::NAN,
                    5 => f64::MIN_POSITIVE,
                    6 => f64::MAX,
                    _ => f64::from_bits(1.0_f64.to_bits() + ((i * 817) % 2309) as u64),
                })
                .collect();
            let mask: Vec<_> = (0..n).map(|i| i % 11 != 8).collect();
            let mut order: Vec<_> = (0..n)
                .filter(|&i| mask[i] && values[i].is_finite())
                .collect();
            order.sort_by(|&i, &j| values[i].total_cmp(&values[j]));
            let mut expected = vec![f64::NAN; n];
            let mut start = 0;
            if order.len() >= 2 {
                for ties in order.chunk_by(|&a, &b| values[a] == values[b]) {
                    let end = start + ties.len();
                    let rank = (start as f64).midpoint((end - 1) as f64) / (order.len() - 1) as f64;
                    for &i in ties {
                        expected[i] = rank;
                    }
                    start = end;
                }
            }
            let mut out = vec![f64::NAN; n];
            scratch.cross(Op::CsRank, &values, &mask, &mut out);
            assert!(
                out.iter()
                    .zip(&expected)
                    .all(|(a, b)| a.to_bits() == b.to_bits())
            );
        }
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

    #[test]
    fn cross_section_medians_preserve_midpoint_rounding() {
        for mut row in [
            vec![-0.0, 0.0],
            vec![f64::MAX, f64::MAX],
            vec![-f64::MAX, f64::MAX],
            vec![f64::from_bits(1), f64::from_bits(2), f64::from_bits(3)],
            (0..109).map(|n| ((n * 29) % 31) as f64).collect(),
            (0..1024).map(|n| ((n * 47) % 257) as f64).collect(),
        ] {
            let mut sorted = row.clone();
            sorted.sort_unstable_by(f64::total_cmp);
            let n = row.len();
            let expected = sorted[(n - 1) / 2].midpoint(sorted[n / 2]);
            assert_eq!(median(&mut row).to_bits(), expected.to_bits());
        }
    }

    #[test]
    fn sparse_groups_and_mask_changes_do_not_leak_between_rows() {
        let groups = [65534, 0, 65534, 1, 0, MISSING_GROUP, 65534, 0];
        let input = [1e16, 1.0, -1e16, -0.0, 2.0, 5.0, 1.0, f64::NAN];
        let mut scratch = CrossScratch::default();
        for mask in [
            [true; 8],
            [false; 8],
            [false, true, false, true, false, true, true, true],
        ] {
            let mut out = [f64::NAN; 8];
            scratch.grouped_demean(&input, &mask, &groups, &mut out);
            for i in 0..input.len() {
                let peers: Vec<_> = (0..input.len())
                    .filter(|&j| {
                        groups[j] != MISSING_GROUP
                            && mask[j]
                            && input[j].is_finite()
                            && groups[j] == groups[i]
                    })
                    .collect();
                let expected = if !peers.contains(&i) {
                    f64::NAN
                } else if peers.len() == 1 {
                    0.0
                } else {
                    input[i] - peers.iter().fold(0.0, |sum, &j| sum + input[j]) / peers.len() as f64
                };
                assert_eq!(out[i].to_bits(), expected.to_bits());
            }
        }
    }
}
