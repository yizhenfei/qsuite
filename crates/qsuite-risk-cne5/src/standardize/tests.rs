use super::*;
use qsuite_core::{SecurityId, TradeDate, cne5::SECTOR_CODES};

fn rows(n: usize) -> Vec<Cne5ExposureRow> {
    (0..n)
        .map(|i| Cne5ExposureRow {
            security_id: SecurityId::parse(&format!("{i:06}.SZ")).unwrap(),
            trade_date: TradeDate::from_ymd(2025, 1, 2).unwrap(),
            styles: [f32::NAN; 10],
            sector_code: SECTOR_CODES[0],
            in_est_universe: true,
            est_weight: f64::NAN,
            specific_ret_c2c: None,
            specific_ret_o2o: None,
        })
        .collect()
}

fn close(actual: f64, expected: f64, tolerance: f64) {
    assert!(
        (actual - expected).abs() <= tolerance,
        "{actual} != {expected}"
    );
}

#[test]
fn winsorizes_before_filling_from_in_pool_peers_only() {
    let mut rows = rows(10);
    for row in &mut rows[1..4] {
        row.sector_code = SECTOR_CODES[1];
    }
    rows[6].sector_code = SECTOR_CODES[2];
    for row in &mut rows[7..] {
        row.in_est_universe = false;
    }
    let mut pool = Pool::new(&rows, &[1.0; 10]).unwrap();
    let mut values = [
        0.,
        1.,
        2.,
        3.,
        100.,
        f64::NAN,
        f64::NAN,
        500.,
        -800.,
        f64::NAN,
    ];
    pool.winsorize_and_fill(&mut values);
    // Median 2, MAD 1. The first sector has just two valid members (0 and 7).
    for (x, expected) in values
        .into_iter()
        .zip([0., 1., 2., 3., 7., 3.5, 0., 7., -3., 3.5])
    {
        assert!((x - expected).abs() <= 1e-14, "{x} != {expected}");
    }
}

#[test]
fn zero_mad_uses_linear_percentiles_and_weights_cap_square_roots() {
    let mut rows = rows(6);
    rows[5].in_est_universe = false;
    let mut pool = Pool::new(&rows, &[1., 4., 9., 16., 10000., f64::NAN]).unwrap();
    let mut values = [-100., 0., 0., 0., 100., 200.];
    pool.winsorize_and_fill(&mut values);
    close(values[0], -96., 1e-13);
    close(values[4], 96., 1e-13);
    close(values[5], 96., 1e-13);

    pool.set_weights(&mut rows);
    assert!((rows.iter().map(|r| r.est_weight).sum::<f64>() - 1.0).abs() <= 1e-15);
    let limit = 4. + 0.96 * (100. - 4.);
    for (row, w) in rows.iter().zip([1., 2., 3., 4., limit, 0.]) {
        close(row.est_weight, w / (10. + limit), 1e-15);
    }
}

#[test]
fn independent_descriptors_recover_each_loading_and_style_slot() {
    // Distinct nonconstant Walsh columns have zero means and pairwise zero dot
    // products. Offsets and unequal scales must disappear before composition.
    let sign = |i: usize, j: usize| {
        if (i & (j + 1)).count_ones().is_multiple_of(2) {
            1.
        } else {
            -1.
        }
    };
    let raw: Vec<[f64; 17]> = (0..32)
        .map(|i| std::array::from_fn(|j| 10. + sign(i, j) * (j + 2) as f64))
        .collect();
    let mut rows = rows(32);
    let (clipped, error) = apply(&mut rows, &[1.; 32], &raw).unwrap();
    assert_eq!(clipped, 0);
    let scale = (31.0_f64 / 32.).sqrt();
    let mut max_error = 0.0_f64;
    for (i, row) in rows.iter().enumerate() {
        let blend = |a: usize, weights: &[f64]| {
            let norm = weights.iter().map(|x| x * x).sum::<f64>().sqrt();
            scale
                * weights
                    .iter()
                    .enumerate()
                    .map(|(j, w)| w * sign(i, a + j))
                    .sum::<f64>()
                / norm
        };
        let expected = [
            scale * sign(i, 0),
            scale * sign(i, 1),
            scale * sign(i, 2),
            blend(3, &[0.74, 0.16, 0.10]),
            0., // Two distinct size values leave no cubic residual.
            scale * sign(i, 6),
            blend(7, &[0.35, 0.35, 0.30]),
            blend(10, &[0.65, 0.35]),
            blend(12, &[0.34, 0.66]),
            blend(14, &[0.38, 0.35, 0.27]),
        ];
        for (stored, x) in row.styles.into_iter().zip(expected) {
            close(f64::from(stored), x, 1e-7);
            max_error = max_error.max((x - f64::from(stored)).abs());
        }
    }
    close(error, max_error, 1e-13);
}

#[test]
fn weighted_projections_use_raw_caps_and_apply_the_same_fit_to_outsiders() {
    let mut rows = rows(8);
    rows[7].in_est_universe = false;
    let caps = [1., 2., 3., 4., 3., 2., 1., 1e20];
    let mut raw = [[f64::NAN; 17]; 8];
    for (i, row) in raw.iter_mut().take(7).enumerate() {
        let x = i as f64 - 3.;
        row[0] = x;
        row[1] = x.abs() + x / 4.;
        row[3] = x.powi(3) + x.abs() + x;
        row[7] = x + x.abs() / 2.;
    }
    raw[7] = raw[1];
    let (clipped, _) = apply(&mut rows, &caps, &raw).unwrap();
    assert_eq!(clipped, 0);
    // Weighted E[x^4]/E[x^2] = 232/40, E[|x|] = 20/16. The even part
    // of beta spans |x| after projecting off size and the intercept.
    let cubic = [-9.6_f64, 3.6, 4.8, 0., -4.8, -3.6, 9.6];
    let cubic_std = (cubic.iter().map(|x| x * x).sum::<f64>() / 6.).sqrt();
    let abs_std = ((28.0_f64 - 144. / 7.) / 6.).sqrt();
    for (i, row) in rows[..7].iter().enumerate() {
        let x = i as f64 - 3.;
        for style in [Cne5Style::Nlsize, Cne5Style::Resvol] {
            close(
                f64::from(row.styles[style as usize]),
                cubic[i] / cubic_std,
                1e-7,
            );
        }
        close(
            f64::from(row.styles[Cne5Style::Liquidity as usize]),
            (x.abs() - 1.25) / abs_std,
            1e-7,
        );
    }
    close(rows[7].est_weight, 0., 0.);
    assert_eq!(
        rows[7].styles.map(f32::to_bits),
        rows[1].styles.map(f32::to_bits)
    );
    let mut members = rows[..7].to_vec();
    apply(&mut members, &caps[..7], &raw[..7]).unwrap();
    assert_eq!(members, rows[..7]);
}

#[test]
fn clipping_is_counted_after_normalization_separately_from_rounding() {
    let mut rows = rows(65);
    rows[64].in_est_universe = false;
    let mut raw = [[0.; 17]; 65];
    raw[63][2] = 100.;
    raw[64][2] = 200.;
    let (clipped, error) = apply(&mut rows, &[1.; 65], &raw).unwrap();
    assert_eq!(clipped, 2);
    close(error, 0., 1e-13);
    for (i, row) in rows.iter().enumerate() {
        close(
            f64::from(row.styles[2]),
            if i >= 63 { 5. } else { -0.125 },
            0.,
        );
    }
}

#[test]
fn collinear_beta_preserves_size_projection_and_missing_columns_are_zero() {
    let mut rows = rows(5);
    let mut raw = [[f64::NAN; 17]; 5];
    for (i, row) in raw.iter_mut().enumerate() {
        let x = i as f64 - 2.;
        row[0] = x;
        row[1] = -2. * x;
        row[3] = x * x + x;
    }
    apply(&mut rows, &[1.; 5], &raw).unwrap();
    for (i, row) in rows.iter().enumerate() {
        let x = i as f64 - 2.;
        close(
            f64::from(row.styles[3]),
            (x * x - 2.) / 3.5_f64.sqrt(),
            1e-7,
        );
        assert_eq!(row.styles[2].to_bits(), 0.0_f32.to_bits());
    }
}

#[test]
fn empty_and_singleton_pools_clear_stale_values_and_reject_invalid_inputs() {
    let mut rows = rows(2);
    let raw = [[1.; 17], [2.; 17]];
    assert!(apply(&mut rows, &[1.], &raw).is_err());
    assert!(apply(&mut rows, &[1., 1.], &raw[..1]).is_err());
    for invalid in [0., -1., f64::NAN, f64::INFINITY, f64::MAX] {
        assert!(apply(&mut rows, &[invalid; 2], &raw).is_err());
    }
    for i in 0..2 {
        rows[i].in_est_universe = false;
        apply(&mut rows, &[1.; 2], &raw).unwrap();
        for row in &rows {
            close(
                row.est_weight,
                if row.in_est_universe { 1. } else { 0. },
                0.,
            );
            assert!(row.styles.iter().all(|x| x.abs() < f32::EPSILON));
        }
    }
    assert_eq!(apply(&mut [], &[], &[]).unwrap().0, 0);
}

#[test]
fn double_precision_check_rejects_bad_center_scale_and_nonfinite_values() {
    let mut rows = rows(3);
    let pool = Pool::new(&rows, &[1.; 3]).unwrap();
    for bad in [[0., 1., 2.], [-2., 0., 2.], [0., f64::NAN, 0.]] {
        assert!(pool.check(&bad, "size").unwrap_err().contains("size"));
    }
    let mut values = [5e8, 5e8 + 1e-6, 5e8 + 2e-6];
    pool.normalize(&mut values, Cne5Style::Size).unwrap();
    pool.check(&values, "size").unwrap();
    close(values[0], -1., 1e-12);

    let raw = [[-1e200; 17], [0.; 17], [1e200; 17]];
    let err = apply(&mut rows, &[1.; 3], &raw).unwrap_err();
    assert!(err.contains("size"));
}
