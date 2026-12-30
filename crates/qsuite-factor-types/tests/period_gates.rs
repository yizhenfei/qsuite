use qsuite_factor_types::gate::{ArenaAdmissionGate, QualityGateConfig, QualityGateExplicit};
use serde_json::json;

#[test]
fn explicit_disable_inherits_without_resurrecting_defaults() {
    let off = json!({"min_ic_periods": null, "min_positive_year_ratio": null,
        "max_single_year_pnl_share": null, "min_positive_month_ratio": null,
        "max_single_month_pnl_share": null});
    let mut arena: ArenaAdmissionGate = serde_json::from_value(off.clone()).unwrap();
    assert!(!arena.is_empty());
    assert_eq!(serde_json::to_value(arena).unwrap(), off);
    let mut gate = QualityGateConfig::default();
    arena.tighten_quality_gate(&mut gate);
    arena.enforce_quality_gate_floors(&mut gate);
    assert_eq!(
        gate,
        serde_json::from_value::<QualityGateConfig>(off).unwrap()
    );
    assert_eq!(
        serde_json::from_str::<QualityGateConfig>("{}").unwrap(),
        QualityGateConfig::default()
    );

    let task = QualityGateConfig {
        min_ic_periods: Some(19),
        min_positive_year_ratio: Some(0.4),
        max_single_year_pnl_share: Some(0.9),
        min_positive_month_ratio: Some(0.55),
        max_single_month_pnl_share: Some(0.7),
        ..Default::default()
    };
    let mut resolved = task.clone();
    let explicit = QualityGateExplicit {
        min_ic_periods: true,
        min_positive_year_ratio: true,
        max_single_year_pnl_share: true,
        min_positive_month_ratio: true,
        max_single_month_pnl_share: true,
        ..Default::default()
    };
    arena.tighten_quality_gate_with_explicit(&mut resolved, explicit);
    assert_eq!(resolved, task);
    let numeric: ArenaAdmissionGate = serde_json::from_value(json!({"min_ic_periods":20,
        "min_positive_year_ratio":0.5, "max_single_year_pnl_share":0.8,
        "min_positive_month_ratio":0.6, "max_single_month_pnl_share":0.6}))
    .unwrap();
    arena.tighten(numeric);
    arena.tighten(numeric);
    assert_eq!(arena, numeric);
    arena.tighten_quality_gate_with_explicit(&mut resolved, explicit);
    let expected =
        serde_json::from_value::<QualityGateConfig>(serde_json::to_value(numeric).unwrap())
            .unwrap();
    assert_eq!(resolved, expected);
    arena.enforce_quality_gate_floors(&mut gate);
    assert_eq!(gate, expected);
    assert_eq!(arena.validate(), Ok(()));
}

#[test]
fn ratio_boundaries_and_nonfinite_values() {
    for field in [
        "min_positive_year_ratio",
        "max_single_year_pnl_share",
        "min_positive_month_ratio",
        "max_single_month_pnl_share",
    ] {
        for ratio in [-0.01, 0., 1., 1.01] {
            let value = json!({field: ratio});
            let gate: QualityGateConfig = serde_json::from_value(value.clone()).unwrap();
            let arena: ArenaAdmissionGate = serde_json::from_value(value).unwrap();
            assert_eq!(gate.validate().is_ok(), (0.0..=1.0).contains(&ratio));
            assert_eq!(arena.validate().is_ok(), gate.validate().is_ok());
        }
    }
    assert!(
        QualityGateConfig {
            min_positive_month_ratio: Some(f64::NAN),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        ArenaAdmissionGate {
            min_ic_periods: Some(Some(usize::MAX)),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}
