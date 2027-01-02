#![expect(
    clippy::float_arithmetic,
    reason = "independent least-squares and error calculations"
)]

use qsuite_risk_cne5::feature::residualize;

type Style = [f64; 10];

fn fixture(n: usize) -> (Vec<Style>, Vec<u32>, Vec<f64>) {
    let styles: Vec<Style> = (0..n)
        .map(|i| {
            std::array::from_fn(|j| f64::from((((i + 2) * (j + 1)) as f64 * 0.127).sin() as f32))
        })
        .collect();
    let sectors: Vec<_> = (0..n).map(|i| 101 + (i % 7) as u32).collect();
    let x = styles
        .iter()
        .enumerate()
        .map(|(i, v)| (i % 7) as f64 + v[0] - 0.8 * v[3] + (i as f64 * 1.41).cos())
        .collect();
    (styles, sectors, x)
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(a, b)| a * b).sum()
}

// Householder QR of the explicit dummy-variable design. Apply the reflectors
// in reverse to [0, ..., 0, (Q' x)_tail] to recover the residual.
fn reference_qr(mut design: Vec<Vec<f64>>, mut x: Vec<f64>) -> Vec<f64> {
    let mut reflectors = Vec::new();
    for j in 0..design.len() {
        let mut v = design[j][j..].to_vec();
        v[0] += dot(&v, &v).sqrt().copysign(v[0]);
        let norm = dot(&v, &v).sqrt();
        assert!(norm > 1e-10);
        for a in &mut v {
            *a /= norm;
        }
        for col in design[j..].iter_mut().chain(std::iter::once(&mut x)) {
            let scale = 2. * dot(&col[j..], &v);
            for (a, b) in col[j..].iter_mut().zip(&v) {
                *a -= scale * b;
            }
        }
        reflectors.push(v);
    }
    x[..design.len()].fill(0.);
    for (j, v) in reflectors.iter().enumerate().rev() {
        let scale = 2. * dot(&x[j..], v);
        for (a, b) in x[j..].iter_mut().zip(v) {
            *a -= scale * b;
        }
    }
    x
}

fn bits(a: &[f64]) -> Vec<u64> {
    a.iter().map(|v| v.to_bits()).collect()
}

#[test]
fn distinct_masks_match_explicit_sector_qr_and_both_precision_checks() {
    let n = 257;
    let (v, g, x) = fixture(n);
    let mut columns = vec![x; 5];
    columns[1][64] = f64::NAN;
    columns[2][64] = f64::INFINITY;
    columns[2][71] += 5.;
    columns[3][65] = f64::NEG_INFINITY;
    columns[4][..180].fill(f64::NAN);
    let original = columns.clone();
    let stats = residualize(&mut columns, &vec![true; n], &g, &v, 10).unwrap();
    assert_eq!(
        (stats.groups, stats.decompositions, stats.recomputed_columns),
        (4, 4, 0)
    );
    let mut max = [0.0_f64; 2];
    for (raw, actual) in original.iter().zip(&columns) {
        let rows: Vec<_> = (0..n).filter(|&i| raw[i].is_finite()).collect();
        let mut z: Vec<Vec<_>> = (101..108)
            .map(|c| rows.iter().map(|&i| f64::from(g[i] == c)).collect())
            .collect();
        z.extend((0..10).map(|j| rows.iter().map(|&i| v[i][j]).collect::<Vec<_>>()));
        let expected = reference_qr(z.clone(), rows.iter().map(|&i| raw[i]).collect());
        assert!(
            actual
                .iter()
                .zip(raw)
                .all(|(a, b)| a.is_nan() == !b.is_finite())
        );
        let r: Vec<_> = rows.iter().map(|&i| actual[i]).collect();
        for (&a, b) in r.iter().zip(expected) {
            assert!((a - b).abs() < 1e-12, "{a} vs {b}");
        }
        let rounded: Vec<_> = r.iter().map(|&a| f64::from(a as f32)).collect();
        for (p, residual) in [&r, &rounded].into_iter().enumerate() {
            for d in &z {
                let error =
                    dot(d, residual).abs() / dot(d, d).sqrt() / dot(residual, residual).sqrt();
                max[p] = max[p].max(error);
            }
        }
    }
    assert!(max[0] <= 1e-12 && max[1] <= 1e-6 && max[1] > 0.);
    assert!((stats.max_error_f64 - max[0]).abs() < 1e-22);
    assert!((stats.max_error_f32 - max[1]).abs() < 1e-18);
}

#[test]
fn one_factorization_for_fifty_columns_and_column_local_retry() {
    let (v, g, x) = fixture(200);
    let mut columns = vec![x.clone(); 50];
    let stats = residualize(&mut columns, &[true; 200], &g, &v, 5).unwrap();
    assert_eq!((stats.groups, stats.decompositions), (1, 1));
    let expected = bits(&columns[0]);
    assert!(columns.iter().all(|r| bits(r) == expected));

    let noisy: Vec<_> = v.iter().zip(&x).map(|(v, a)| v[0] + 1e-8 * a).collect();
    let mut batch = vec![noisy.clone(), vec![f64::NAN; 200], x.clone(), noisy, x];
    batch[4][3] = f64::NAN;
    let stats = residualize(&mut batch, &[true; 200], &g, &v, 5).unwrap();
    assert_eq!(
        (stats.groups, stats.decompositions, stats.recomputed_columns),
        (3, 3, 2)
    );
    assert_eq!(bits(&batch[2]), expected);
    assert_eq!(bits(&batch[0]), bits(&batch[3]));
    for (r, baseline) in batch[0].iter().zip(&columns[0]) {
        assert!((r - 1e-8 * baseline).abs() < 1e-14);
    }
    assert_eq!(stats.insufficient_columns, 1);
    assert!(batch[1].iter().all(|x| x.is_nan()));
}

#[test]
fn sample_threshold_and_residual_degrees_of_freedom_use_actual_rank() {
    let (v, mut g, x) = fixture(30);
    let mut columns = vec![x.clone(), x.clone()];
    columns[1][0] = f64::NAN;
    let stats = residualize(&mut columns, &[true; 30], &g, &v, 1).unwrap();
    assert_eq!(stats.insufficient_columns, 1);
    assert!(columns[0].iter().all(|x| x.is_finite()));
    assert!(columns[1].iter().all(|x| x.is_nan()));
    for (i, c) in g.iter_mut().enumerate() {
        *c = 1 + i as u32;
    }
    for count in [1, 2] {
        g[..count].fill(1);
        let mut columns = vec![x.clone()];
        let stats = residualize(&mut columns, &[true; 30], &g, &v, 1).unwrap();
        assert_eq!(stats.insufficient_columns, 1);
        assert!(columns[0].iter().all(|x| x.is_nan()));
    }
    let mut columns = vec![x.clone()];
    let stats = residualize(&mut columns, &[true; 30], &g, &[[0.1; 10]; 30], 10).unwrap();
    assert_eq!(
        (stats.insufficient_columns, stats.rank_deficient_columns),
        (0, 1)
    );
    assert!((columns[0][0] - (x[0] - x[1]) / 2.).abs() < 1e-14);
    assert!((columns[0][1] + columns[0][0]).abs() < 1e-14);
    assert!(columns[0][2..].iter().all(|v| v.to_bits() == 0));
}

#[test]
fn pool_extension_preserves_missing_cells_and_only_zeroes_fitting_residuals() {
    let (mut v, mut g, _) = fixture(46);
    let mut reference = [true; 46];
    reference[40..].fill(false);
    g[0] = 0;
    g[1] = 900;
    g[2] = 901;
    g[3] = 901;
    g[40] = 900;
    g[41] = 902;
    v[4][0] = f64::NAN;
    v[44][0] = f64::INFINITY;
    for row in &mut v {
        row[1..].fill(f64::NAN);
    }
    let mut x: Vec<_> = v
        .iter()
        .zip(g.iter())
        .map(|(s, &c)| c as f64 / 100. + 2. * s[0])
        .collect();
    x[0] = 123.;
    x[4] = 10.;
    x[44] = 123.;
    x[40] += 3.;
    x[42] -= 5.;
    x[43] = f64::NAN;
    let mut batch = vec![x.clone(), x.clone(), x];
    batch[1][1] = f64::NAN;
    batch[2][42] = f64::NAN;
    let stats = residualize(&mut batch, &reference, &g, &v, 1).unwrap();
    assert_eq!((stats.groups, stats.zero_columns), (2, 3));
    for r in &batch {
        for i in [0, 4, 41, 43, 44] {
            assert!(r[i].is_nan());
        }
        assert!(r[5..40].iter().all(|z| z.to_bits() == 0));
    }
    assert!((batch[0][40] - 3.).abs() < 1e-12);
    assert!((batch[0][42] + 5.).abs() < 1e-12);
    assert!(batch[1][40].is_nan() && batch[2][42].is_nan());
    assert_eq!(bits(&batch[0][..40]), bits(&batch[2][..40]));
}

#[test]
fn dependent_exposures_require_the_same_within_sector_relations_outside() {
    let (mut v, mut g, x) = fixture(68);
    let mut reference = [true; 68];
    reference[64..].fill(false);
    g[67] = 500;
    for (s, &c) in v.iter_mut().zip(&g) {
        s[1] = 3. * s[0] + (c % 2) as f64;
        s[2] = c as f64;
    }
    v[65][1] += 0.01;
    v[66][2] -= 1.;
    let mut baseline = vec![x.clone()];
    residualize(&mut baseline, &reference, &g, &v, 1).unwrap();
    let mut columns = vec![x, vec![7.; 68]];
    let stats = residualize(&mut columns, &reference, &g, &v, 3).unwrap();
    assert_eq!(
        (
            stats.rank_deficient_columns,
            stats.recomputed_columns,
            stats.zero_columns
        ),
        (2, 2, 1)
    );
    for (a, b) in columns[0][..65].iter().zip(&baseline[0]) {
        assert!((a - b).abs() < 1e-12, "{a} vs {b}");
    }
    for r in &columns {
        assert!(r[65..].iter().all(|v| v.is_nan()));
    }
}

#[test]
fn rank_zero_and_exactly_zero_exposures_still_remove_the_intercept() {
    let mut styles = [[0.; 10]; 33];
    styles[32][1] = 1.;
    let mut reference = [true; 33];
    reference[31..].fill(false);
    let mut batch = vec![(0..33).map(f64::from).collect(), vec![0.; 33]];
    let stats = residualize(&mut batch, &reference, &[1; 33], &styles, 2).unwrap();
    assert_eq!((stats.rank_deficient_columns, stats.zero_columns), (2, 1));
    for (i, r) in batch[0][..32].iter().enumerate() {
        assert!((r - (i as f64 - 15.)).abs() < 1e-13);
    }
    assert!(batch[0][32].is_nan());
}

#[test]
fn near_collinearity_and_subtraction_cancellation_rebuild_from_fitting_rows() {
    let (mut v, _, x) = fixture(128);
    let mut columns = vec![x.clone()];
    for (i, s) in v.iter_mut().enumerate() {
        s[0] = (i % 2) as f64;
        s[1] = s[0] + ((i / 2) % 2) as f64 * 2.0_f64.powi(-32);
    }
    let direction: Vec<_> = (0..128).map(|i| ((i / 2) % 2) as f64).collect();
    let expected = reference_qr(
        vec![vec![1.; 128], v.iter().map(|s| s[0]).collect(), direction],
        x.clone(),
    );
    let stats = residualize(&mut columns, &[true; 128], &[1; 128], &v, 2).unwrap();
    assert_eq!(
        (stats.recomputed_columns, stats.rank_deficient_columns),
        (1, 0)
    );
    for (a, b) in columns[0].iter().zip(expected) {
        assert!((a - b).abs() < 1e-12);
    }
    for (i, s) in v.iter_mut().enumerate() {
        s[1] = s[0] + ((i / 2) % 2) as f64 * 2.0_f64.powi(-44);
    }
    let stats = residualize(&mut columns, &[true; 128], &[1; 128], &v, 2).unwrap();
    assert_eq!(stats.rank_deficient_columns, 1);

    v[0][0] = 1e20;
    let mut columns = vec![x.clone()];
    columns[0][0] = f64::NAN;
    let stats = residualize(&mut columns, &[true; 128], &[1; 128], &v, 1).unwrap();
    assert_eq!(
        (stats.recomputed_columns, stats.rank_deficient_columns),
        (1, 0)
    );
    let expected = reference_qr(
        vec![vec![1.; 127], v[1..].iter().map(|s| s[0]).collect()],
        x[1..].to_vec(),
    );
    for (a, b) in columns[0][1..].iter().zip(expected) {
        assert!((a - b).abs() < 1e-12);
    }
}

#[test]
fn invalid_shapes_and_numerical_failures_are_errors() {
    let (mut v, g, x) = fixture(50);
    let mut batch = vec![x.clone()];
    for k in [0, 11] {
        assert!(residualize(&mut batch, &[true; 50], &g, &v, k).is_err());
    }
    assert!(residualize(&mut batch, &[true; 50], &g[..49], &v, 1).is_err());
    assert!(residualize(&mut batch, &[true; 50], &g, &v[..49], 1).is_err());
    assert!(residualize(&mut batch, &[true; 49], &g[..49], &v[..49], 1).is_err());
    assert_eq!(bits(&batch[0]), bits(&x));
    assert_eq!(residualize(&mut [], &[], &[], &[], 1).unwrap().groups, 0);

    for (scale, msg) in [(1e40, "f32"), (1e-43, "orthogonality"), (1e200, "norm")] {
        let mut columns = vec![x.clone(), x.iter().map(|v| v * scale).collect()];
        let error = residualize(&mut columns, &[true; 50], &g, &v, 1).unwrap_err();
        assert!(error.contains("column 1") && error.contains(msg), "{error}");
    }
    let mut reference = [true; 50];
    reference[49] = false;
    batch[0][49] = 1e40;
    assert!(
        residualize(&mut batch, &reference, &g, &v, 1)
            .unwrap_err()
            .contains("row 49")
    );
    v[0][0] = 1e200;
    assert!(
        residualize(&mut batch, &reference, &g, &v, 1)
            .unwrap_err()
            .contains("QR pivot")
    );
}

#[test]
fn multi_pivot_qr_matches_independent_directions_and_keeps_singletons_zero() {
    let (mut v, mut g, x) = fixture(180);
    g[0] = 901;
    g[1..3].fill(902);
    let mut baseline = vec![x.clone()];
    residualize(&mut baseline, &[true; 180], &g, &v, 7).unwrap();
    for (row, &sector) in v.iter_mut().zip(&g) {
        row[7] = 2. * row[0] + row[4] - row[6];
        row[8] = row[7] - row[2] + (sector % 3) as f64;
        row[9] = row[7];
    }
    let mut projected = vec![x];
    let stats = residualize(&mut projected, &[true; 180], &g, &v, 10).unwrap();
    assert_eq!(stats.rank_deficient_columns, 1);
    assert_eq!(projected[0][0].to_bits(), 0);
    assert!((projected[0][1] + projected[0][2]).abs() < 1e-13);
    for (a, b) in projected[0].iter().zip(&baseline[0]) {
        assert!((a - b).abs() < 1e-12);
    }
}
