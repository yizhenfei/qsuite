#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use qsuite_factor::{RankSorter, stats};

pub fn zscore(values: &mut [(usize, f64)]) {
    if values.is_empty() {
        return;
    }
    let raw: Vec<f64> = values.iter().map(|&(_, x)| x).collect();
    let mut scratch = Vec::with_capacity(raw.len());
    if let Some(params) = stats::fit_zscore(&raw, &mut scratch) {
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
        if let Some(params) = stats::fit_zscore(&ref_vals, &mut scratch) {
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
}
