#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

const EPSILON: f64 = 1e-12;

fn median(len: usize, value_at: impl Fn(usize) -> f64) -> f64 {
    let mid = len / 2;
    if len.is_multiple_of(2) {
        value_at(mid - 1).midpoint(value_at(mid))
    } else {
        value_at(mid)
    }
}

fn winsorize(values: &mut [(usize, f64)]) -> Option<(f64, f64)> {
    values.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    let center = median(values.len(), |i| values[i].1);
    let mut deviations: Vec<_> = values.iter().map(|&(_, x)| (x - center).abs()).collect();
    deviations.sort_unstable_by(f64::total_cmp);
    let mad = median(deviations.len(), |i| deviations[i]);
    if mad > EPSILON {
        let width = 3.0 * 1.4826 * mad;
        for (_, value) in values {
            *value = value.clamp(center - width, center + width);
        }
        Some((center - width, center + width))
    } else {
        None
    }
}

pub fn zscore(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    let _ = winsorize(values);
    standardize(values);
}

pub fn standardize(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    let (scale, mean, std) = moments(values);
    for (_, v) in values {
        *v = normalized(*v, scale, mean, std);
    }
}
fn moments(values: &[(usize, f64)]) -> (f64, f64, f64) {
    let scale = values.iter().map(|&(_, x)| x.abs()).fold(EPSILON, f64::max);
    let n = values.len() as f64;
    let mean = values.iter().map(|&(_, x)| x / scale).sum::<f64>() / n;
    let std = (values
        .iter()
        .map(|&(_, x)| (x / scale - mean).powi(2))
        .sum::<f64>()
        / n)
        .sqrt();
    (scale, mean, std)
}
fn normalized(x: f64, scale: f64, mean: f64, std: f64) -> f64 {
    if std * scale <= EPSILON {
        0.0
    } else {
        (x / scale - mean) / std
    }
}

/// Fit the transform on today's reference population and apply it to all rows.
pub fn preprocess_section(
    values: &mut [(usize, f64)],
    mode: crate::FeaturePreprocess,
    within: Option<&dyn Fn(usize) -> bool>,
) {
    use crate::FeaturePreprocess::*;
    if mode == None {
        return;
    }
    let Some(keep) = within else {
        match mode {
            CsRank => rank(values),
            CsZscore => zscore(values),
            None => {}
        }
        return;
    };
    let mut reference: Vec<_> = values.iter().copied().filter(|&(i, _)| keep(i)).collect();
    if reference.is_empty() {
        for (_, x) in values {
            *x = f64::NAN;
        }
        return;
    }
    if mode == CsZscore {
        let bounds = winsorize(&mut reference);
        let (scale, mean, std) = moments(&reference);
        for (_, x) in values {
            if let Some((lo, hi)) = bounds {
                *x = x.clamp(lo, hi);
            }
            *x = normalized(*x, scale, mean, std);
        }
    } else {
        reference.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        let last = reference.len() - 1;
        for (_, x) in values {
            let left = reference.partition_point(|v| v.1 < *x);
            let right = reference.partition_point(|v| v.1 <= *x);
            let mid = if left == right {
                (left as f64 - 0.5).clamp(0., last as f64)
            } else {
                (left as f64).midpoint((right - 1) as f64)
            };
            *x = if last == 0 {
                0.
            } else {
                mid / last as f64 - 0.5
            };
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
    values.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    let width = (values.len() - 1) as f64;
    let mut start = 0;
    while start < values.len() {
        let mut end = start + 1;
        while end < values.len() && values[end].1 == values[start].1 {
            end += 1;
        }
        let percentile = (start as f64).midpoint((end - 1) as f64) / width - 0.5;
        for (_, value) in &mut values[start..end] {
            *value = percentile;
        }
        start = end;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zscore_clips_mad_and_standardizes() {
        let raw = [1.0, 2.0, 3.0, 4.0, 100.0];
        let clipped = [1.0, 2.0, 3.0, 4.0, 3.0 + 3.0 * 1.4826];
        let mut values: Vec<_> = raw.into_iter().enumerate().collect();
        zscore(&mut values);
        let mean = clipped.iter().sum::<f64>() / 5.0;
        let variance = clipped.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / 5.0;
        for (idx, value) in &values {
            assert!((value - (clipped[*idx] - mean) / variance.sqrt()).abs() < EPSILON);
        }
        assert!(values.iter().map(|x| x.1).sum::<f64>().abs() < EPSILON);
        assert!((values.iter().map(|x| x.1.powi(2)).sum::<f64>() / 5.0 - 1.0).abs() < EPSILON);
        let mut constant = [(0, 5.0), (1, 5.0)];
        zscore(&mut constant);
        assert_eq!(constant, [(0, 0.0), (1, 0.0)]);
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
}
