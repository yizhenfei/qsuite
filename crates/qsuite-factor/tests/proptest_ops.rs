#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use proptest::prelude::*;
use qsuite_core::{BarInterval, BarTime, Board, MarketDomain, SecurityInfo, TradeDate};
use qsuite_factor::{
    BuiltinField, ColumnBuffer, FactorSpec, LoadedColumns, MarketPanel, RankSorter, UniverseMask,
    check_factor, evaluate_on_panel,
    stats::{
        STAT_EPSILON, fit_zscore, median_in_place, median_sorted, rank_empirical_unit,
        rank_values_with_sorter,
    },
};

fn arb_special_or_finite_f64() -> impl Strategy<Value = f64> {
    prop_oneof![
        Just(-0.0_f64),
        Just(0.0_f64),
        Just(f64::MIN_POSITIVE),
        Just(-f64::MIN_POSITIVE),
        Just(1.0_f64),
        Just(-1.0_f64),
        Just(1e12_f64),
        Just(-1e12_f64),
        (-1e6_f64..=1e6_f64),
        (-5..=5_i32).prop_map(|k| f64::from(k) * 0.25),
    ]
}

fn build_panel(dates: usize, assets: usize, close_values: Vec<f64>) -> (MarketPanel, UniverseMask) {
    let bar_dates: Vec<TradeDate> = (0..dates)
        .map(|i| TradeDate::from_ymd(2024, 1, (i + 1) as u8).unwrap())
        .collect();
    let asset_ids: Vec<String> = (0..assets)
        .map(|j| format!("{:06}.SH", 600000 + j))
        .collect();
    let securities: Vec<SecurityInfo> = asset_ids
        .iter()
        .map(|code| {
            SecurityInfo::stock(code.parse().unwrap(), Board::Main, "S", bar_dates[0], None)
                .unwrap()
        })
        .collect();
    let mut loaded = LoadedColumns::default();
    loaded.numeric.insert(
        BuiltinField::AdjClose,
        ColumnBuffer::contiguous(close_values, assets),
    );
    let panel = MarketPanel {
        market: MarketDomain::CnA,
        interval: BarInterval::D1,
        asset_ids,
        calendar_offset: 0,
        loaded,
        eval_start_idx: 0,
        latest_bar_time: BarTime::from_cn_a_trade_date(*bar_dates.last().unwrap()),
        securities,
        bar_times: bar_dates
            .into_iter()
            .map(BarTime::from_cn_a_trade_date)
            .collect(),
        adj_factor: ColumnBuffer::contiguous(vec![1.0; dates * assets], assets),
        trade_status: ColumnBuffer::contiguous(vec![None; dates * assets], assets),
        risk_status: ColumnBuffer::contiguous(vec![None; dates * assets], assets),
        sector_group: ColumnBuffer::contiguous(vec![0; dates * assets], assets),
        industry_group: ColumnBuffer::contiguous(vec![0; dates * assets], assets),
        subindustry_group: ColumnBuffer::contiguous(vec![0; dates * assets], assets),
    };
    let mask = UniverseMask::new(dates, assets, vec![true; dates * assets]).unwrap();
    (panel, mask)
}

fn eval_expr(expr: &str, panel: &MarketPanel, mask: &UniverseMask) -> Vec<f64> {
    let spec = FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();
    let checked = check_factor(&spec).unwrap();
    evaluate_on_panel(&checked, panel, mask).unwrap().values
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn rank_sorter_matches_total_cmp_small_and_radix_paths(
        small in prop::collection::vec(arb_special_or_finite_f64(), 1..=64),
        large in prop::collection::vec(arb_special_or_finite_f64(), 256..=320),
    ) {
        let mut sorter = RankSorter::default();
        for values in [small, large] {
            let mut actual: Vec<usize> = (0..values.len()).collect();
            let mut expected: Vec<usize> = (0..values.len()).collect();
            sorter.sort(&values, &mut actual);
            expected.sort_by(|&a, &b| values[a].total_cmp(&values[b]));

            let mut perm = actual.clone();
            perm.sort_unstable();
            prop_assert_eq!(perm, (0..values.len()).collect::<Vec<_>>());

            for pair in actual.windows(2) {
                prop_assert!(values[pair[0]].total_cmp(&values[pair[1]]).is_le());
            }
            let actual_bits: Vec<u64> = actual.iter().map(|&i| values[i].to_bits()).collect();
            let expected_bits: Vec<u64> = expected.iter().map(|&i| values[i].to_bits()).collect();
            prop_assert_eq!(actual_bits, expected_bits);
        }
    }

    #[test]
    fn rank_values_invariants_bounds_order_ties_sum_and_affine(
        ints in prop::collection::vec(-10_000_i64..=10_000_i64, 2..=320),
        a in 1..=100_i64,
        b in -10_000..=10_000_i64,
    ) {
        let values: Vec<f64> = ints.iter().map(|&x| x as f64).collect();
        let transformed: Vec<f64> = ints.iter().map(|&x| (a * x + b) as f64).collect();

        let mut sorter = RankSorter::default();
        let mut order = Vec::new();
        let mut ranks = vec![f64::NAN; values.len()];
        rank_values_with_sorter(&mut sorter, &values, &mut order, |idx, r| {
            ranks[idx] = r;
        });

        let mut ranks_t = vec![f64::NAN; values.len()];
        rank_values_with_sorter(&mut sorter, &transformed, &mut order, |idx, r| {
            ranks_t[idx] = r;
        });

        for &r in &ranks {
            prop_assert!(r.is_finite());
            prop_assert!((0.0..=1.0).contains(&r));
        }
        let sum: f64 = ranks.iter().sum();
        prop_assert!((sum - values.len() as f64 / 2.0).abs() < 1e-9);

        for i in 0..values.len() {
            prop_assert!((ranks[i] - ranks_t[i]).abs() < 1e-12);
        }
        // Check order & ties against sorted positions (O(n log n)).
        for pair in order.windows(2) {
            let (i, j) = (pair[0], pair[1]);
            if transformed[i] < transformed[j] {
                prop_assert!(ranks_t[i] < ranks_t[j]);
            } else if transformed[i] == transformed[j] {
                prop_assert_eq!(ranks_t[i], ranks_t[j]);
            }
        }
    }

    #[test]
    fn median_in_place_equals_median_sorted_and_negation_equivariant(
        values in prop::collection::vec(-1e9_f64..=1e9_f64, 1..=128),
    ) {
        let mut copy = values.clone();
        let m = median_in_place(&mut copy);
        let mut sorted = values.clone();
        sorted.sort_by(f64::total_cmp);
        let m_sorted = median_sorted(sorted.len(), |i| sorted[i]);
        prop_assert_eq!(m.to_bits(), m_sorted.to_bits());
        prop_assert!(m >= *sorted.first().unwrap() && m <= *sorted.last().unwrap());

        let mut negated: Vec<f64> = values.iter().map(|x| -x).collect();
        let m_neg = median_in_place(&mut negated);
        prop_assert!((m_neg + m).abs() < 1e-12 * m.abs().max(1.0));
    }

    #[test]
    fn fit_zscore_mean_std_monotonicity_and_sign_flip(
        values in prop::collection::vec(-1e4_f64..=1e4_f64, 2..=128),
    ) {
        let mut scratch = Vec::new();
        let params = fit_zscore(&values, &mut scratch).unwrap();
        let outputs: Vec<f64> = values.iter().map(|&x| params.apply(x)).collect();
        prop_assert!(outputs.iter().all(|x| x.is_finite()));

        let n = outputs.len() as f64;
        let mean = outputs.iter().sum::<f64>() / n;
        prop_assert!(mean.abs() < 1e-9);

        if params.std * params.scale > STAT_EPSILON {
            let std = (outputs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n).sqrt();
            prop_assert!((std - 1.0).abs() < 1e-9, "std={std}");
        }

        let mut sorted = values.clone();
        sorted.sort_by(f64::total_cmp);
        for pair in sorted.windows(2) {
            prop_assert!(params.apply(pair[0]) <= params.apply(pair[1]) + 1e-12);
        }

        let negated: Vec<f64> = values.iter().map(|x| -x).collect();
        let params_neg = fit_zscore(&negated, &mut scratch).unwrap();
        for &x in &values {
            prop_assert!((params_neg.apply(-x) + params.apply(x)).abs() < 1e-9);
        }
    }

    #[test]
    fn rank_empirical_unit_bounds_and_monotonicity(
        mut ref_vals in prop::collection::vec(-1e5_f64..=1e5_f64, 1..=64),
        q1 in -1.2e5_f64..=1.2e5_f64,
        q2 in -1.2e5_f64..=1.2e5_f64,
    ) {
        ref_vals.sort_by(f64::total_cmp);
        let (lo, hi) = if q1 <= q2 { (q1, q2) } else { (q2, q1) };
        let r_lo = rank_empirical_unit(&ref_vals, lo);
        let r_hi = rank_empirical_unit(&ref_vals, hi);
        prop_assert!((0.0..=1.0).contains(&r_lo));
        prop_assert!((0.0..=1.0).contains(&r_hi));
        prop_assert!(r_lo <= r_hi + 1e-12);
    }

    #[test]
    fn panel_eval_cs_rank_ts_mean_properties(
        dates in 4..=8_usize,
        assets in 4..=7_usize,
        raw in prop::collection::vec(prop_oneof![1 => Just(f64::NAN), 4 => 1.0_f64..=1000.0_f64], 56..=56),
    ) {
        let close = raw[..dates * assets].to_vec();
        let (panel, mask) = build_panel(dates, assets, close.clone());

        let ranked = eval_expr("cs_rank(close)", &panel, &mask);
        let ranked_twice = eval_expr("cs_rank(cs_rank(close))", &panel, &mask);
        for i in 0..close.len() {
            if close[i].is_nan() {
                prop_assert!(ranked[i].is_nan());
            } else if ranked[i].is_finite() {
                prop_assert!((0.0..=1.0).contains(&ranked[i]));
                prop_assert!((ranked[i] - ranked_twice[i]).abs() < 1e-12);
            }
        }

        let mean3 = eval_expr("ts_mean(close, 3)", &panel, &mask);
        for t in 0..dates {
            for a in 0..assets {
                let idx = t * assets + a;
                let y = mean3[idx];
                if !y.is_nan() {
                    prop_assert!(t >= 2);
                    let window = [
                        close[(t - 2) * assets + a],
                        close[(t - 1) * assets + a],
                        close[idx],
                    ];
                    let finite: Vec<f64> = window.into_iter().filter(|v| v.is_finite()).collect();
                    prop_assert!(!finite.is_empty());
                    let expected = finite.iter().sum::<f64>() / finite.len() as f64;
                    let lo = finite.iter().copied().fold(f64::INFINITY, f64::min);
                    let hi = finite.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                    prop_assert!((y - expected).abs() < 1e-9, "y={y}, expected={expected}");
                    prop_assert!(y >= lo - 1e-9 && y <= hi + 1e-9);
                }
            }
        }
    }
}

#[test]
fn fit_zscore_constant_is_zero() {
    let mut scratch = Vec::new();
    for c in [-123.45, 0.0, 42.0] {
        let params = fit_zscore(&[c; 8], &mut scratch).unwrap();
        assert_eq!(params.apply(c), 0.0);
    }
}

#[test]
fn panel_eval_all_nan_is_safe() {
    let (panel, mask) = build_panel(5, 4, vec![f64::NAN; 20]);
    for expr in [
        "cs_rank(close)",
        "cs_zscore(close)",
        "ts_mean(close, 3)",
        "ts_std(close, 3)",
    ] {
        let values = eval_expr(expr, &panel, &mask);
        assert_eq!(values.len(), 20);
        assert!(
            values.iter().all(|v| v.is_nan()),
            "expected all NaN for {expr}"
        );
    }
}
