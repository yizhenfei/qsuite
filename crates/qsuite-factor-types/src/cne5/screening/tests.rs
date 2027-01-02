use super::*;
use serde_json::json;

#[test]
fn empty_filter_preserves_existing_encoding_and_kind_requires_a_rule() {
    let empty = Cne5Filter::default();
    assert!(empty.is_empty());
    assert_eq!(serde_json::to_value(empty).unwrap(), json!({}));
    assert!(empty.validate(false).is_ok());
    assert!(empty.available(None, false));
    assert!(empty.matches(None, false));
    assert_eq!(empty.effective_ret_kind(), Cne5ReturnKind::O2o);
    let kind: Cne5Filter = serde_json::from_value(json!({"cne5_ret_kind": "c2c"})).unwrap();
    assert!(kind.validate(false).is_err());
    assert!(kind.validate(true).is_ok());
    assert_eq!(kind.effective_ret_kind(), Cne5ReturnKind::C2c);
    assert!(serde_json::from_value::<Cne5Filter>(json!({"max_r2_typo": 0.5})).is_err());
}

#[test]
fn rejects_nonfinite_thresholds_and_enforces_each_domain() {
    let mut rule = Cne5Filter {
        max_r2_total: Some(0.),
        max_r2_style: Some(1.),
        min_pure_rank_ic_ann_ir_5d: Some(-1.25),
        min_abs_pure_rank_ic_ann_ir_5d: Some(0.),
        cne5_ret_kind: Some(Cne5ReturnKind::C2c),
    };
    assert!(rule.validate(false).is_ok());
    for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 1.1] {
        rule.max_r2_total = Some(v);
        assert!(rule.validate(false).is_err());
        rule.max_r2_total = Some(1.);
        rule.max_r2_style = Some(v);
        assert!(rule.validate(false).is_err());
        rule.max_r2_style = Some(0.);
        rule.min_pure_rank_ic_ann_ir_5d = Some(v);
        assert_eq!(rule.validate(false).is_ok(), v.is_finite());
        rule.min_pure_rank_ic_ann_ir_5d = None;
        rule.min_abs_pure_rank_ic_ann_ir_5d = Some(v);
        assert_eq!(rule.validate(false).is_ok(), v.is_finite() && v >= 0.);
        rule.min_abs_pure_rank_ic_ann_ir_5d = None;
    }
}

#[test]
fn boundary_rules_are_inclusive_and_retention_still_checks_both_r_squared_caps() {
    let rule = Cne5Filter {
        max_r2_total: Some(0.5),
        max_r2_style: Some(0.25),
        min_pure_rank_ic_ann_ir_5d: Some(-1.5),
        min_abs_pure_rank_ic_ann_ir_5d: Some(1.5),
        ..Default::default()
    };
    let metrics = Cne5Metrics::from(&Cne5SignalSummary {
        r2_total_mean: Some(0.5),
        r2_style_mean: Some(0.25),
        pure_rank_ic_ann_ir_5d: Some(-1.5),
        pure_rank_ic_ann_ir_1d: Some(50.),
        ic_retention_5d: Some(0.75),
        ..Default::default()
    });
    assert_eq!(metrics.ic_retention_5d, Some(0.75));
    assert!(rule.available(Some(&metrics), false));
    assert!(rule.matches(Some(&metrics), false));
    assert!(!rule.matches(None, false));
    assert!(!rule.available(None, false));
    for ir in [
        None,
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(-1.75),
        Some(1.),
    ] {
        let row = Cne5Metrics {
            pure_rank_ic_ann_ir_5d: ir,
            ..metrics
        };
        assert_eq!(
            rule.available(Some(&row), false),
            ir.is_some_and(f64::is_finite)
        );
        assert!(!rule.matches(Some(&row), false));
        assert!(rule.matches(Some(&row), true));
    }
    for cap in [None, Some(f64::NAN), Some(f64::NEG_INFINITY), Some(0.51)] {
        let total = Cne5Metrics {
            r2_total_mean: cap,
            ..metrics
        };
        let style = Cne5Metrics {
            r2_style_mean: cap,
            ..metrics
        };
        for row in [total, style] {
            assert!(!rule.matches(Some(&row), true));
            assert!(!rule.matches(Some(&row), false));
        }
    }
    let only_abs = Cne5Filter {
        min_abs_pure_rank_ic_ann_ir_5d: Some(1.5),
        ..Default::default()
    };
    let sparse = Cne5Metrics {
        pure_rank_ic_ann_ir_5d: Some(-2.),
        ..Default::default()
    };
    assert!(only_abs.matches(Some(&sparse), false));
}

#[test]
fn selection_counts_candidates_and_summarizes_each_finite_member_series() {
    let members = [
        (17, 0.875, Some(0.25), None),
        (3, 0.125, None, Some(2.)),
        (6, 0.625, None, Some(-2.)),
        (9, 0.375, None, None),
    ]
    .into_iter()
    .map(|(id, total, style, ir)| {
        (
            id,
            Cne5Metrics {
                r2_total_mean: Some(total),
                r2_style_mean: style,
                pure_rank_ic_ann_ir_5d: ir,
                ic_retention_5d: None,
            },
        )
    })
    .collect();
    let selection = Cne5Selection::new(Cne5ReturnKind::C2c, 11, 2, members);
    assert_eq!(
        selection.coverage,
        Cne5Coverage {
            ret_kind: Cne5ReturnKind::C2c,
            candidate_count: 11,
            evaluated_count: 11,
            missing_count: 0,
            invalid_count: 2,
        }
    );
    assert_eq!(selection.members.len(), 4);
    assert_eq!(
        selection.summary,
        Cne5Summary {
            r2_total_mean: Some(Cne5Distribution {
                mean: 0.5,
                p25: 0.3125,
                p50: 0.5,
                p75: 0.6875
            }),
            r2_style_mean: Some(Cne5Distribution {
                mean: 0.25,
                p25: 0.25,
                p50: 0.25,
                p75: 0.25
            }),
            pure_rank_ic_ann_ir_5d: Some(Cne5Distribution {
                mean: 0.,
                p25: -1.,
                p50: 0.,
                p75: 1.
            }),
        }
    );
    let json = serde_json::to_string(&selection).unwrap();
    assert_eq!(
        serde_json::from_str::<Cne5Selection>(&json).unwrap(),
        selection
    );
    assert_eq!(
        Cne5Distribution::of([f64::NAN, f64::INFINITY].into_iter()),
        None
    );
    let empty = Cne5Selection::new(Cne5ReturnKind::O2o, 5, 5, BTreeMap::new());
    assert_eq!(empty.summary, Cne5Summary::default());
    assert_eq!(empty.coverage.invalid_count, 5);
}
