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

fn winsorize(values: &mut [(usize, f64)]) {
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
    }
}

pub fn zscore(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    winsorize(values);
    standardize(values);
}

pub fn standardize(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    let scale = values.iter().map(|&(_, x)| x.abs()).fold(EPSILON, f64::max);
    let n = values.len() as f64;
    let mean = values.iter().map(|&(_, x)| x / scale).sum::<f64>() / n;
    let std = (values
        .iter()
        .map(|&(_, x)| (x / scale - mean).powi(2))
        .sum::<f64>()
        / n)
        .sqrt();
    for (_, value) in values {
        *value = if std * scale <= EPSILON {
            0.0
        } else {
            (*value / scale - mean) / std
        };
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
}
