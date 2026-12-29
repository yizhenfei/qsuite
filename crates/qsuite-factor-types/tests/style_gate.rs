use qsuite_core::MarketDomain;
use qsuite_factor_types::gate::{ArenaAdmissionGate, StyleFailure::*, StyleGateConfig};
use serde_json::json;

#[test]
fn style_gate_reports_direction_and_rejects_missing_data_for_active_constraints() {
    let gate = StyleGateConfig {
        min_corr_vol: Some(-0.1),
        max_corr_vol: Some(0.2),
        max_abs_corr_vol: Some(0.3),
        min_corr_size: Some(-0.3),
        max_corr_size: Some(0.2),
        max_abs_corr_size: Some(0.2),
    };
    assert!(gate.validate().is_ok());
    assert!(gate.failures(Some(-0.1), Some(0.2)).is_empty());
    assert!(gate.failures(Some(0.2), Some(-0.2)).is_empty());
    assert_eq!(
        gate.failures(Some(0.22), Some(-0.25)),
        [HighCorrVol, HighAbsCorrSize]
    );
    assert_eq!(
        gate.failures(Some(-0.16), Some(-0.31)),
        [LowCorrVol, LowCorrSize, HighAbsCorrSize]
    );
    assert_eq!(
        gate.failures(Some(0.31), Some(0.23)),
        [HighCorrVol, HighAbsCorrVol, HighCorrSize, HighAbsCorrSize]
    );
    for missing in [None, Some(f64::NAN), Some(f64::NEG_INFINITY)] {
        assert_eq!(
            gate.failures(missing, missing),
            [
                LowCorrVol,
                HighCorrVol,
                HighAbsCorrVol,
                LowCorrSize,
                HighCorrSize,
                HighAbsCorrSize
            ]
        );
        assert!(
            StyleGateConfig::default()
                .failures(missing, missing)
                .is_empty()
        );
    }
}

#[test]
fn style_gate_validates_every_market_and_numeric_bound() {
    for field in StyleGateConfig::FIELDS {
        for x in [-1.0, 0.0, 1.0, 1.01, -1.01] {
            let gate: StyleGateConfig = serde_json::from_value(json!({field:x})).unwrap();
            let valid = if field.contains("abs") {
                (0.0..=1.0).contains(&x)
            } else {
                (-1.0..=1.0).contains(&x)
            };
            assert_eq!(
                gate.validate_for_market(MarketDomain::CnA, "all-stock")
                    .is_ok(),
                valid
            );
            assert_eq!(
                gate.validate_for_market(MarketDomain::CnA, " ALL-ETF ")
                    .is_ok(),
                valid && field.ends_with("vol")
            );
            assert!(
                gate.validate_for_market(MarketDomain::Crypto, "")
                    .unwrap_err()
                    .contains(field)
            );
        }
    }
    let mut gate = StyleGateConfig {
        max_corr_vol: Some(f64::NAN),
        ..Default::default()
    };
    gate.tighten(StyleGateConfig {
        max_corr_vol: Some(0.4),
        ..Default::default()
    });
    assert_eq!(gate.validate(), Err("style_gate.max_corr_vol"));
    assert!(serde_json::from_value::<StyleGateConfig>(json!({"max_corr_liq":0.1})).is_err());
}

#[test]
fn style_gate_intersection_allows_single_point_and_preserves_both_sources() {
    let mut arena = ArenaAdmissionGate {
        min_corr_size: Some(0.1),
        max_corr_size: Some(0.3),
        max_abs_corr_size: Some(0.2),
        min_corr_vol: Some(-0.6),
        max_corr_vol: Some(-0.1),
        max_abs_corr_vol: Some(0.6),
        ..Default::default()
    };
    let task = ArenaAdmissionGate {
        min_corr_size: Some(0.0),
        max_corr_size: Some(0.15),
        max_abs_corr_size: Some(0.1),
        min_corr_vol: Some(-0.5),
        max_corr_vol: Some(0.5),
        max_abs_corr_vol: Some(0.1),
        ..Default::default()
    };
    let mut reverse = task;
    reverse.tighten(arena);
    arena.tighten(task);
    assert_eq!(arena, reverse);
    assert!(!arena.is_empty());
    assert_eq!(arena.validate(), Ok(()));
    assert_eq!(
        serde_json::to_value(arena).unwrap(),
        json!({
            "min_corr_size":0.1, "max_corr_size":0.15, "max_abs_corr_size":0.1,
            "min_corr_vol":-0.5, "max_corr_vol":-0.1, "max_abs_corr_vol":0.1
        })
    );
    assert!(
        arena
            .style_gate()
            .failures(Some(-0.1), Some(0.1))
            .is_empty()
    );
    for field in ["max_abs_corr_size", "max_abs_corr_vol"] {
        let mut empty = arena;
        empty.tighten(serde_json::from_value(json!({field:0.09})).unwrap());
        assert!(empty.validate().unwrap_err().contains(field));
    }
    let legacy: ArenaAdmissionGate =
        serde_json::from_value(json!({"min_margin_bps": 0.5})).unwrap();
    assert!(legacy.style_gate().is_empty());
    assert_eq!(
        serde_json::to_value(legacy).unwrap(),
        json!({"min_margin_bps":0.5})
    );
}
