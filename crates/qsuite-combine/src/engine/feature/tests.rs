use super::FoldDatasetBundle;
use crate::FeaturePlan;
use qsuite_risk_cne5::feature::residualize_reported;

#[test]
fn all_missing_rows_are_removed_after_slicing_without_shifting_labels_or_groups() {
    for kind in 0..3 {
        let mut data = FoldDatasetBundle {
            x: vec![
                f32::NAN,
                f32::NAN,
                2.,
                f32::NAN,
                f32::NAN,
                f32::NAN,
                0.,
                0.,
                3.,
                4.,
            ],
            y: vec![11., 22., 33., 44., 55.],
            w: Some(vec![1., 2., 3., 4., 5.]),
            g: (kind == 0).then(|| vec![2, 1, 2]),
            day_counts: (kind == 1).then(|| vec![2, 1, 2]),
        };
        data.retain_usable(2, 0, "training").unwrap();
        assert_eq!(data.x.len(), 6);
        assert!(data.x[1].is_nan());
        assert_eq!(data.x[0].to_bits(), 2f32.to_bits());
        assert_eq!(&data.x[2..], &[0., 0., 3., 4.]);
        assert_eq!(data.y, vec![22., 44., 55.]);
        assert_eq!(data.w, Some(vec![2., 4., 5.]));
        assert_eq!(data.g, (kind == 0).then(|| vec![1, 2]));
        assert_eq!(data.day_counts, (kind == 1).then(|| vec![1, 0, 2]));
        data.x.fill(f32::NAN);
        let e = data.retain_usable(2, 7, "validation").unwrap_err();
        assert!(e.to_string().contains("fold 7 has no usable validation"));
    }
}

#[test]
fn reporting_excludes_history_without_changing_the_solver() {
    let n = 50;
    let sectors = vec![1; n];
    let reference = vec![true; n];
    let mut x = vec![vec![1.; n], vec![f64::NAN; n], vec![0.; n]];
    let mut v = vec![[0.; 10]; n];
    for (i, row) in v.iter_mut().enumerate() {
        row[0] = (i % 3) as f64;
        x[2][i] = (i % 5) as f64;
    }
    let mut all = x.clone();
    let report =
        residualize_reported(&mut x, &reference, &sectors, &v, 2, &[false, false, true]).unwrap();
    let other = residualize_reported(&mut all, &reference, &sectors, &v, 2, &[true; 3]).unwrap();
    assert_eq!(report.groups, 2);
    assert_eq!(report.decompositions, other.decompositions);
    assert_eq!(report.rank_deficient_columns, 1);
    assert_eq!(report.recomputed_columns, 1);
    assert_eq!(report.insufficient_columns, 0);
    assert_eq!(report.zero_columns, 0);
    assert_eq!(report.valid_cells, n as u64);
    assert_eq!(other.insufficient_columns, 1);
    assert_eq!(other.zero_columns, 1);
    assert_eq!(other.valid_cells, 2 * n as u64);
    for (a, b) in x.iter().flatten().zip(all.iter().flatten()) {
        assert_eq!(a.to_bits(), b.to_bits());
    }
    assert!(residualize_reported(&mut x, &reference, &sectors, &v, 2, &[true]).is_err());
}

#[test]
fn out_of_bounds_column_cannot_enter_the_rolling_plan() {
    let mut plan = FeaturePlan::new(2);
    assert!(plan.include(0..10, &[0, 2], false).is_err());
}
