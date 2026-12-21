#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use crate::RankSorter;

pub const STAT_EPSILON: f64 = 1e-12;
pub const MAD_CONSISTENCY: f64 = 1.4826;
pub const MAD_SCALE: f64 = 3.0 * MAD_CONSISTENCY;

pub fn median_in_place(values: &mut [f64]) -> f64 {
    let n = values.len();
    debug_assert!(n > 0);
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

pub fn median_sorted(len: usize, value_at: impl Fn(usize) -> f64) -> f64 {
    debug_assert!(len > 0);
    value_at((len - 1) / 2).midpoint(value_at(len / 2))
}

pub fn mad_bounds_from_deviations(center: f64, deviations: &mut [f64]) -> Option<(f64, f64)> {
    mad_bounds_with_sigma(center, deviations, 3.0)
}

pub fn mad_bounds_with_sigma(
    center: f64,
    deviations: &mut [f64],
    clip_sigma: f64,
) -> Option<(f64, f64)> {
    if deviations.is_empty() {
        return None;
    }
    let mad = median_in_place(deviations);
    if mad > STAT_EPSILON {
        let width = (clip_sigma * MAD_CONSISTENCY) * mad;
        Some((center - width, center + width))
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ZscoreParams {
    pub bounds: Option<(f64, f64)>,
    pub scale: f64,
    pub mean: f64,
    pub std: f64,
}

impl ZscoreParams {
    pub fn apply(&self, x: f64) -> f64 {
        let clamped = match self.bounds {
            Some((lo, hi)) => x.clamp(lo, hi),
            None => x,
        };
        apply_standardize(clamped, self.scale, self.mean, self.std)
    }
}

pub fn standardize_moments(values: impl ExactSizeIterator<Item = f64> + Clone) -> (f64, f64, f64) {
    let scale = values.clone().map(f64::abs).fold(STAT_EPSILON, f64::max);
    let n = values.len() as f64;
    let mean = values.clone().map(|x| x / scale).sum::<f64>() / n;
    let std = (values.map(|x| (x / scale - mean).powi(2)).sum::<f64>() / n).sqrt();
    (scale, mean, std)
}

pub fn apply_standardize(x: f64, scale: f64, mean: f64, std: f64) -> f64 {
    if std * scale <= STAT_EPSILON {
        0.0
    } else {
        (x / scale - mean) / std
    }
}

pub fn fit_zscore(values: &[f64], scratch: &mut Vec<f64>) -> Option<ZscoreParams> {
    fit_zscore_with_sigma(values, 3.0, scratch)
}

pub fn fit_zscore_with_sigma(
    values: &[f64],
    clip_sigma: f64,
    scratch: &mut Vec<f64>,
) -> Option<ZscoreParams> {
    if values.is_empty() {
        return None;
    }
    scratch.clear();
    scratch.extend_from_slice(values);
    let center = median_in_place(scratch);
    for x in scratch.iter_mut() {
        *x = (*x - center).abs();
    }
    let bounds = mad_bounds_with_sigma(center, scratch, clip_sigma);
    let (scale, mean, std) = standardize_moments(values.iter().map(|&x| match bounds {
        Some((lo, hi)) => x.clamp(lo, hi),
        None => x,
    }));
    Some(ZscoreParams {
        bounds,
        scale,
        mean,
        std,
    })
}

pub fn rank_unit_value(start: usize, end: usize, len: usize) -> f64 {
    (start as f64).midpoint((end - 1) as f64) / (len - 1) as f64
}

pub fn rank_unit_sorted(values: &[f64], order: &[usize], mut emit: impl FnMut(usize, f64)) {
    let n = order.len();
    if n < 2 {
        return;
    }
    let mut start = 0;
    while start < n {
        let i = order[start];
        if start + 1 == n || values[order[start + 1]] != values[i] {
            emit(i, start as f64 / (n - 1) as f64);
            start += 1;
            continue;
        }
        let mut end = start + 2;
        while end < n && values[order[end]] == values[i] {
            end += 1;
        }
        let rank = rank_unit_value(start, end, n);
        for &idx in &order[start..end] {
            emit(idx, rank);
        }
        start = end;
    }
}

pub fn rank_values_with_sorter(
    sorter: &mut RankSorter,
    values: &[f64],
    order: &mut Vec<usize>,
    emit: impl FnMut(usize, f64),
) {
    order.clear();
    order.extend(0..values.len());
    sorter.sort(values, order);
    rank_unit_sorted(values, order, emit);
}

pub fn rank_empirical_unit(sorted_ref: &[f64], x: f64) -> f64 {
    debug_assert!(!sorted_ref.is_empty());
    let last = sorted_ref.len() - 1;
    if last == 0 {
        return 0.5;
    }
    let left = sorted_ref.partition_point(|&v| v < x);
    let right = sorted_ref.partition_point(|&v| v <= x);
    let mid = if left == right {
        (left as f64 - 0.5).clamp(0.0, last as f64)
    } else {
        (left as f64).midpoint((right - 1) as f64)
    };
    mid / last as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BuiltinField, ColumnBuffer, LoadedColumns, MarketPanel, UniverseMask,
        fill_base_investable_row, is_base_investable,
    };
    use qsuite_core::{Board, RiskStatus, SecurityInfo, TradeDate, TradeStatus};
    use std::collections::HashMap;

    #[test]
    fn zscore_golden_cases_cover_zero_mad_population_std_and_scale() {
        let mut scratch = Vec::new();
        // Zero MAD: [1, 1, 1, 10] -> skips winsorizing; mean=3.25, pop std=sqrt(15.1875)
        let zero_mad = [1.0, 1.0, 1.0, 10.0];
        let params = fit_zscore(&zero_mad, &mut scratch).unwrap();
        assert!(params.bounds.is_none());
        let expected_last = 3.0_f64.sqrt();
        assert!((params.apply(10.0) - expected_last).abs() < 1e-12);
        assert!((params.apply(1.0) + expected_last / 3.0).abs() < 1e-12);

        // [1, 2, 3] -> mean=2, pop std=sqrt(2/3), last element = sqrt(1.5)
        let seq = [1.0, 2.0, 3.0];
        let params = fit_zscore(&seq, &mut scratch).unwrap();
        assert!((params.apply(3.0) - 1.5_f64.sqrt()).abs() < 1e-12);
        assert!((params.apply(2.0)).abs() < 1e-12);
        assert!((params.apply(1.0) + 1.5_f64.sqrt()).abs() < 1e-12);

        // Outliers with positive MAD are winsorized to med ± 3 * 1.4826 * MAD
        let outlier = [1.0, 2.0, 3.0, 4.0, 100.0];
        let params = fit_zscore(&outlier, &mut scratch).unwrap();
        let hi = 3.0 + MAD_SCALE;
        let clipped = [1.0, 2.0, 3.0, 4.0, hi];
        let mean = clipped.iter().sum::<f64>() / 5.0;
        let std = (clipped.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / 5.0).sqrt();
        for x in outlier {
            let expected = (x.clamp(3.0 - MAD_SCALE, hi) - mean) / std;
            assert!((params.apply(x) - expected).abs() < 1e-12);
        }

        // Constant, singleton, empty
        let params = fit_zscore(&[5.0, 5.0], &mut scratch).unwrap();
        assert_eq!(params.apply(5.0), 0.0);
        let params = fit_zscore(&[7.0], &mut scratch).unwrap();
        assert_eq!(params.apply(7.0), 0.0);
        assert!(fit_zscore(&[], &mut scratch).is_none());

        // Large magnitude stays finite via max-abs scaling
        let large = [1e200, 2e200];
        let params = fit_zscore(&large, &mut scratch).unwrap();
        assert_eq!(params.apply(1e200), -1.0);
        assert_eq!(params.apply(2e200), 1.0);
    }

    #[test]
    fn median_and_rank_handle_ties_signed_zero_and_extremes() {
        assert_eq!(
            median_in_place(&mut [-0.0, 0.0]).to_bits(),
            0.0_f64.to_bits()
        );
        assert_eq!(median_in_place(&mut [f64::MAX, f64::MAX]), f64::MAX);
        assert_eq!(median_in_place(&mut [-f64::MAX, f64::MAX]), 0.0);

        let vals = [3.0, -0.0, 0.0, 1.0];
        let mut sorter = RankSorter::default();
        let mut order = Vec::new();
        let mut out = vec![f64::NAN; vals.len()];
        rank_values_with_sorter(&mut sorter, &vals, &mut order, |i, r| out[i] = r);
        assert_eq!(out[1], 0.5 / 3.0);
        assert_eq!(out[2], 0.5 / 3.0);
        assert_eq!(out[3], 2.0 / 3.0);
        assert_eq!(out[0], 1.0);

        // Empirical rank on singleton and ties
        assert_eq!(rank_empirical_unit(&[5.0], 99.0), 0.5);
        assert_eq!(rank_empirical_unit(&[1.0, 2.0, 2.0, 5.0], 2.0), 0.5);
        assert_eq!(rank_empirical_unit(&[1.0, 2.0, 2.0, 5.0], -10.0), 0.0);
        assert_eq!(rank_empirical_unit(&[1.0, 2.0, 2.0, 5.0], 100.0), 1.0);
    }

    #[test]
    fn base_investable_excludes_all_six_invalid_states() {
        let d0 = TradeDate::from_ymd(2024, 1, 2).unwrap();
        let d1 = TradeDate::from_ymd(2024, 1, 3).unwrap();
        let make_sec = |i: u32, delist| {
            SecurityInfo::stock(
                format!("6000{i:02}.SH").parse().unwrap(),
                Board::Main,
                "S",
                d0,
                delist,
            )
            .unwrap()
        };
        // 0: normal investable
        // 1: ST
        // 2: Suspended
        // 3: zero volume
        // 4: delisted on d1
        // 5: out of mask
        // 6: missing status (None)
        let securities = vec![
            make_sec(0, None),
            make_sec(1, None),
            make_sec(2, None),
            make_sec(3, None),
            make_sec(4, Some(d1)),
            make_sec(5, None),
            make_sec(6, None),
        ];
        let n = securities.len();
        let mut numeric = HashMap::new();
        numeric.insert(
            BuiltinField::AdjVolume,
            ColumnBuffer::contiguous(
                vec![
                    100.0, 100.0, 100.0, 0.0, 100.0, 100.0, 100.0, // d0
                    100.0, 100.0, 100.0, 0.0, 100.0, 100.0, 100.0, // d1
                ],
                n,
            ),
        );
        let panel = MarketPanel {
            market: qsuite_core::MarketDomain::CnA,
            interval: qsuite_core::BarInterval::D1,
            calendar_offset: 0,
            loaded: LoadedColumns {
                numeric,
                boolean: HashMap::new(),
            },
            bar_times: vec![
                qsuite_core::BarTime::from_cn_a_trade_date(d0),
                qsuite_core::BarTime::from_cn_a_trade_date(d1),
            ],
            eval_start_idx: 0,
            latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(d1),
            asset_ids: Vec::new(),
            securities,
            adj_factor: ColumnBuffer::contiguous(vec![1.0; 2 * n], n),
            trade_status: ColumnBuffer::contiguous(
                vec![
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Suspended),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    None,
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Suspended),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    Some(TradeStatus::Trading),
                    None,
                ],
                n,
            ),
            risk_status: ColumnBuffer::contiguous(
                vec![
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::St),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::St),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                    Some(RiskStatus::Normal),
                ],
                n,
            ),
            sector_group: ColumnBuffer::contiguous(vec![0; 2 * n], n),
            industry_group: ColumnBuffer::contiguous(vec![0; 2 * n], n),
            subindustry_group: ColumnBuffer::contiguous(vec![0; 2 * n], n),
        };
        let mask = UniverseMask::new(
            2,
            n,
            vec![
                true, true, true, true, true, false, true, // d0
                true, true, true, true, true, false, true, // d1
            ],
        )
        .unwrap();
        let mut row0 = vec![false; n];
        let mut row1 = vec![false; n];
        fill_base_investable_row(&panel, &mask, 0, &mut row0);
        fill_base_investable_row(&panel, &mask, 1, &mut row1);
        assert_eq!(row0, [true, false, false, false, true, false, false]);
        assert_eq!(row1, [true, false, false, false, false, false, false]);
        for col in 0..n {
            assert_eq!(is_base_investable(&panel, &mask, 0, col), row0[col]);
            assert_eq!(is_base_investable(&panel, &mask, 1, col), row1[col]);
        }

        // Missing AdjVolume fails closed
        let mut no_vol = panel.clone();
        no_vol.loaded.numeric.remove(&BuiltinField::AdjVolume);
        fill_base_investable_row(&no_vol, &mask, 0, &mut row0);
        assert!(row0.iter().all(|&b| !b));
        assert!(!is_base_investable(&no_vol, &mask, 0, 0));
    }
}
