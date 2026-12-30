use super::{fit, fm_return, nw_tstat};

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= 1e-12,
        "{actual:.16e} vs {expected:.16e}"
    );
}

// Independent dense least squares by Givens QR on [X | y]. Use every
// indicator explicitly, without demeaning or forming normal equations.
fn dense_ols(design: &[Vec<f64>], y: &[f64]) -> (Vec<f64>, Vec<f64>, f64) {
    let p = design[0].len();
    let mut upper = vec![vec![0.0_f64; p + 1]; p];
    for (x, &value) in design.iter().zip(y) {
        let mut row = x.clone();
        row.push(value);
        for (j, pivot) in upper.iter_mut().enumerate() {
            let norm = pivot[j].hypot(row[j]);
            if norm <= 0.0 {
                continue;
            }
            let (c, s) = (pivot[j] / norm, row[j] / norm);
            for (a, b) in pivot[j..].iter_mut().zip(&mut row[j..]) {
                (*a, *b) = (c * *a + s * *b, c * *b - s * *a);
            }
        }
    }
    let mut coefficients = vec![0.0; p];
    for (j, row) in upper.iter().enumerate().rev() {
        assert!(row[j].abs() > 1e-10, "rank deficient test fixture");
        let tail = (j + 1..p).map(|k| row[k] * coefficients[k]).sum::<f64>();
        coefficients[j] = (row[p] - tail) / row[j];
    }
    let residual: Vec<_> = design
        .iter()
        .zip(y)
        .map(|(x, value)| value - x.iter().zip(&coefficients).map(|(a, b)| a * b).sum::<f64>())
        .collect();
    let mean = y.iter().sum::<f64>() / y.len() as f64;
    let sst = y.iter().map(|v| (v - mean).powi(2)).sum::<f64>();
    let sse = residual.iter().map(|v| v * v).sum::<f64>();
    (coefficients, residual, 1.0 - sse / sst)
}

fn sample_zscore(values: &[f64]) -> Vec<f64> {
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let ss = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>();
    let std = (ss / (values.len() - 1) as f64).sqrt();
    values.iter().map(|v| (v - mean) / std).collect()
}

fn fixture(n: usize) -> (Vec<f64>, Vec<[f64; 10]>, Vec<u32>) {
    let mut signal = Vec::new();
    let mut style = Vec::new();
    let mut sectors = Vec::new();
    for i in 0..n {
        let sector = (i * 17) % 31;
        let shift = sector as f64 / 15.0 - 1.0;
        let x: [f64; 10] = std::array::from_fn(|j| {
            let angle = (i + 1) as f64 * (j + 2) as f64 * 0.137;
            angle.sin() + 0.2 * shift + j as f64 * 0.05
        });
        let noise = (i as f64 * 1.73).cos() * 0.4;
        signal.push(3.0 + 0.9 * x[0] - 0.6 * x[7] + shift + noise);
        sectors.push(801010 + sector as u32 * 10);
        style.push(x);
    }
    (signal, style, sectors)
}

#[test]
fn fwl_matches_dense_41_column_qr_and_separate_intercept_regression() {
    let (mut signal, style, sectors) = fixture(497);
    signal[42] = 1e20;
    signal[391] = -1e20;
    let result = fit(&signal, &style, &sectors).unwrap();
    assert!(!result.ridge);

    let mut sorted = signal.clone();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted[sorted.len() / 2];
    let mut deviations: Vec<_> = sorted.iter().map(|s| (s - mid).abs()).collect();
    deviations.sort_by(f64::total_cmp);
    let width = 5.0 * deviations[deviations.len() / 2];
    let clipped: Vec<_> = signal
        .iter()
        .map(|s| s.clamp(mid - width, mid + width))
        .collect();
    let y = sample_zscore(&clipped);

    let mut codes = sectors.clone();
    codes.sort_unstable();
    codes.dedup();
    let design: Vec<_> = style
        .iter()
        .zip(&sectors)
        .map(|(x, sector)| {
            let mut row = x.to_vec();
            row.extend(codes.iter().map(|c| f64::from(c == sector)));
            row
        })
        .collect();
    assert_eq!(design[0].len(), 41);
    let (coefficients, residual, r2) = dense_ols(&design, &y);
    for (actual, expected) in result.gamma.iter().zip(&coefficients) {
        close(*actual, *expected);
    }
    assert_eq!(result.industry.len(), codes.len());
    for (j, &(code, eta)) in result.industry.iter().enumerate() {
        assert_eq!(code, codes[j]);
        close(eta, coefficients[10 + j]);
    }
    assert_eq!(result.residual.len(), residual.len());
    for (actual, expected) in result.residual.iter().zip(residual) {
        close(*actual, expected);
    }
    close(result.r2_total, r2);

    let with_intercept: Vec<_> = style
        .iter()
        .map(|x| {
            let mut row = x.to_vec();
            row.push(1.0);
            row
        })
        .collect();
    let (_, _, style_r2) = dense_ols(&with_intercept, &y);
    close(result.r2_style, style_r2);
    assert!(result.r2_total > result.r2_style + 0.1);
}

#[test]
fn pure_style_has_no_usable_residual_at_minimum_sample_size() {
    let (_, mut style, sectors) = fixture(100);
    let signal = sample_zscore(&style.iter().map(|x| x[0]).collect::<Vec<_>>());
    for (x, &s) in style.iter_mut().zip(&signal) {
        x[0] = s;
    }
    let result = fit(&signal, &style, &sectors).unwrap();
    assert!(!result.ridge);
    close(result.gamma[0], 1.0);
    close(result.r2_total, 1.0);
    close(result.r2_style, 1.0);
    assert!(result.residual.iter().all(|v| v.abs() < 1e-12));
    assert!(fm_return(&result.residual, &[1.0; 100], &[Some(0.1); 100]).is_none());
}

#[test]
fn small_sectors_pool_at_three_and_force_one_intercept_below_three() {
    let (signal, style, mut sectors) = fixture(155);
    sectors[..2].fill(123);
    sectors[2] = 456;
    let pooled = fit(&signal, &style, &sectors).unwrap();
    assert_eq!(pooled.industry.len(), 32);
    assert_eq!(pooled.industry[0].0, 0);
    close(pooled.residual[..3].iter().sum(), 0.0);
    sectors[..3].fill(999);
    let explicit = fit(&signal, &style, &sectors).unwrap();
    close(explicit.industry[0].1, pooled.industry[0].1);
    close(explicit.r2_total, pooled.r2_total);

    sectors[2] = sectors[3];
    let common = fit(&signal, &style, &sectors).unwrap();
    assert_eq!(common.industry.len(), 1);
    assert_eq!(common.industry[0].0, 0);
    close(common.r2_total, common.r2_style);
}

#[test]
fn zero_mad_uses_interpolated_percentiles_and_zero_styles_need_damping() {
    let mut signal = [0.0; 100];
    signal[..4].copy_from_slice(&[-102.0, -2.0, 4.0, 204.0]);
    let result = fit(&signal, &[[0.0; 10]; 100], &[7; 100]).unwrap();
    assert!(result.ridge);
    close(result.r2_total, 0.0);
    close(result.r2_style, 0.0);
    signal[0] = -3.0;
    signal[3] = 6.0;
    for (actual, expected) in result.residual.iter().zip(sample_zscore(&signal)) {
        close(*actual, expected);
    }
}

#[test]
fn percentile_interpolation_and_standardization_avoid_overflow_across_zero() {
    let mut signal = [f64::MAX; 100];
    signal[0] = -f64::MAX;
    let result = fit(&signal, &[[0.0; 10]; 100], &[1; 100]).unwrap();
    assert_eq!(result.residual.len(), 100);
    // Any two distinct levels in a 1:99 split have these sample z-scores.
    close(result.residual[0], -9.9);
    for &value in &result.residual[1..] {
        close(value, 0.1);
    }
}

#[test]
fn collinear_styles_use_one_diagonal_retry() {
    let (signal, mut style, sectors) = fixture(310);
    for x in &mut style {
        x[9] = x[1];
    }
    let result = fit(&signal, &style, &sectors).unwrap();
    assert!(result.ridge);
    assert!(result.r2_total > 0.8);
    for j in 0..10 {
        let cross = style
            .iter()
            .zip(&result.residual)
            .map(|(x, r)| x[j] * r)
            .sum::<f64>();
        close(cross, 1e-10 * result.gamma[j]);
    }
}

#[test]
fn industry_only_style_is_absorbed_by_fwl_but_explains_signal_without_dummies() {
    let (mut signal, mut style, sectors) = fixture(311);
    for ((s, x), &code) in signal.iter_mut().zip(&mut style).zip(&sectors) {
        *s = (f64::from(code) - 801160.0) / 150.0;
        x[0] = *s;
    }
    let result = fit(&signal, &style, &sectors).unwrap();
    assert!(result.ridge);
    close(result.gamma[0], 0.0);
    close(result.r2_total, 1.0);
    close(result.r2_style, 1.0);
    for (&s, &code) in sample_zscore(&signal).iter().zip(&sectors) {
        let (_, eta) = result.industry.iter().find(|(c, _)| *c == code).unwrap();
        close(*eta, s);
    }
}

#[test]
fn large_duplicate_columns_still_admit_the_damped_solution() {
    let signal: Vec<_> = (0..5000)
        .map(|i| if i % 2 == 0 { -5.0 } else { 5.0 })
        .collect();
    let style: Vec<_> = signal.iter().map(|&s| [s; 10]).collect();
    let result = fit(&signal, &style, &[1; 5000]).unwrap();
    assert!(result.ridge);
    close(result.r2_total, 1.0);
    close(result.r2_style, 1.0);
}

#[test]
fn invalid_days_and_unsolvable_normal_equations_are_skipped() {
    let (mut signal, mut style, sectors) = fixture(100);
    assert!(fit(&signal[..99], &style[..99], &sectors[..99]).is_none());
    assert!(fit(&signal, &style[..99], &sectors).is_none());
    assert!(fit(&signal, &style, &sectors[..99]).is_none());
    assert!(fit(&[1.0; 100], &style, &sectors).is_none());
    assert!(fit(&[1.1e90; 100], &style, &sectors).is_none());
    assert!(
        fit(
            &signal.iter().map(|s| s * 1e-16).collect::<Vec<_>>(),
            &style,
            &sectors
        )
        .is_none()
    );
    style[0][1] = f64::MAX;
    assert!(fit(&signal, &style, &sectors).is_none());
    style[0][1] = f64::INFINITY;
    assert!(fit(&signal, &style, &sectors).is_none());
    style[0][1] = 1.0;
    signal[0] = f64::NAN;
    assert!(fit(&signal, &style, &sectors).is_none());
}

#[test]
fn fm_standardizes_only_eligible_rows_then_fits_weighted_intercept() {
    let alpha = [10.0, 12.0, 14.0, 1e5, 9e4, 3e5, 2e5, f64::NAN, 8e4];
    let weights = [1.0, 2.0, 3.0, 0.0, -1.0, 1.0, f64::INFINITY, 2.0, 2.0];
    let specific = [
        Some(2.0),
        Some(7.0),
        Some(8.0),
        Some(1.0),
        Some(1.0),
        None,
        Some(1.0),
        Some(1.0),
        Some(f64::NAN),
    ];
    assert!(fm_return(&alpha, &weights, &specific).is_some_and(|r| r > 0.0));
    // z = [-1, 0, 1]. Weighted sums of z, r, zr and z² are 2, 40, 22 and 4.
    close(fm_return(&alpha, &weights, &specific).unwrap(), 52.0 / 20.0);
    close(
        fm_return(&alpha, &weights.map(|w| w * 1e-15), &specific).unwrap(),
        2.6,
    );
}

#[test]
fn fm_rejects_misalignment_and_degenerate_intersections() {
    let x = [1.0, 2.0];
    let y = [Some(1.0), Some(2.0)];
    // Two distinct eligible rows are enough. A flat response has a zero slope.
    assert_eq!(fm_return(&x, &x, &[Some(1.0); 2]), Some(0.0));
    assert!(fm_return(&x, &x[..1], &y).is_none());
    assert!(fm_return(&x, &x, &y[..1]).is_none());
    assert!(fm_return(&x, &x, &[None, Some(1.0)]).is_none());
    assert!(fm_return(&[1.0; 2], &x, &y).is_none());
    assert!(fm_return(&x, &[1.0, 1e-20], &y).is_none());
}

#[test]
fn newey_west_bartlett_weights_use_full_sample_denominator() {
    // Mean 3, unnormalized autocovariances 10, -5, 4, -4, 0.
    let values = [1.0, 4.0, 2.0, 5.0, 3.0];
    assert!(nw_tstat(&values, 2) > nw_tstat(&values, 0));
    close(nw_tstat(&values, 0).unwrap(), 15.0 / 10_f64.sqrt());
    close(nw_tstat(&values, 2).unwrap(), 15.0 / 6_f64.sqrt());
    close(
        nw_tstat(&values.map(|x| -0.01 * x), 4).unwrap(),
        -15.0 / 3.6_f64.sqrt(),
    );
    close(nw_tstat(&[-1.0, 1.0], 1).unwrap(), 0.0);
}

#[test]
fn newey_west_needs_finite_variation_and_observations_beyond_lag() {
    assert_eq!(nw_tstat(&[1.0, 2.0], 1), Some(6.0));
    assert!(nw_tstat(&[], 0).is_none());
    assert!(nw_tstat(&[1.0], 0).is_none());
    assert!(nw_tstat(&[0.1; 100], 4).is_none());
    assert!(nw_tstat(&[1.0, f64::NAN], 0).is_none());
    assert!(nw_tstat(&[1.0, 2.0], 2).is_none());
    assert!(nw_tstat(&[1.0, 2.0], usize::MAX).is_none());
}
