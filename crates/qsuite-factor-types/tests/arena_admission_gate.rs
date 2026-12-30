use qsuite_factor_types::gate::{ArenaAdmissionGate, QualityGateConfig, QualityGateExplicit};

#[test]
fn arena_admission_gate_validate_rejects_invalid_rank_ic_and_ann_ir() {
    for bad_ic in [0.0, -0.01, 1.0001, f64::NAN, f64::INFINITY] {
        let gate = ArenaAdmissionGate {
            min_rank_ic: Some(bad_ic),
            ..Default::default()
        };
        assert_eq!(gate.validate(), Err("arena_admission_gate.min_rank_ic"));
    }
    for bad_ir in [0.0, -0.5, f64::NAN, f64::NEG_INFINITY] {
        let gate = ArenaAdmissionGate {
            min_rank_ic_ann_ir: Some(bad_ir),
            ..Default::default()
        };
        assert_eq!(
            gate.validate(),
            Err("arena_admission_gate.min_rank_ic_ann_ir")
        );
    }
    let valid = ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.25),
        min_margin_bps: Some(15.0),
        min_rank_autocorr_1d: Some(0.8),
        min_rank_ic: Some(0.009),
        min_rank_ic_ann_ir: Some(1.531),
        ..Default::default()
    };
    assert_eq!(valid.validate(), Ok(()));
}

#[test]
fn arena_admission_gate_tighten_and_floor_enforcement_cover_all_fields() {
    let mut base = ArenaAdmissionGate::default();
    base.tighten(ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.40),
        min_margin_bps: Some(10.0),
        min_rank_autocorr_1d: Some(0.70),
        min_rank_ic: Some(0.009),
        min_rank_ic_ann_ir: Some(1.2),
        ..Default::default()
    });
    assert_eq!(base.min_rank_ic, Some(0.009));
    assert_eq!(base.min_rank_ic_ann_ir, Some(1.2));

    base.tighten(ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.25),
        min_margin_bps: Some(15.0),
        min_rank_autocorr_1d: Some(0.80),
        min_rank_ic: Some(0.020),
        min_rank_ic_ann_ir: Some(1.531),
        ..Default::default()
    });
    assert_eq!(base.max_two_sided_turnover, Some(0.25));
    assert_eq!(base.min_margin_bps, Some(15.0));
    assert_eq!(base.min_rank_autocorr_1d, Some(0.80));
    assert_eq!(base.min_rank_ic, Some(0.020));
    assert_eq!(base.min_rank_ic_ann_ir, Some(1.531));

    // enforce_quality_gate_floors: both None -> Some and Some -> min/max paths
    let mut qg_none = QualityGateConfig {
        max_two_sided_turnover: None,
        min_margin_bps: 5.0,
        min_rank_autocorr_1d: None,
        min_rank_ic_mean: 0.010,
        min_rank_ic_ann_ir: 0.8,
        ..Default::default()
    };
    base.enforce_quality_gate_floors(&mut qg_none);
    assert_eq!(qg_none.max_two_sided_turnover, Some(0.25));
    assert_eq!(qg_none.min_margin_bps, 15.0);
    assert_eq!(qg_none.min_rank_autocorr_1d, Some(0.80));
    assert_eq!(qg_none.min_rank_ic_mean, 0.020);
    assert_eq!(qg_none.min_rank_ic_ann_ir, 1.531);

    let mut qg_stricter = QualityGateConfig {
        max_two_sided_turnover: Some(0.15),
        min_margin_bps: 20.0,
        min_rank_autocorr_1d: Some(0.90),
        min_rank_ic_mean: 0.030,
        min_rank_ic_ann_ir: 2.0,
        ..Default::default()
    };
    base.enforce_quality_gate_floors(&mut qg_stricter);
    assert_eq!(qg_stricter.max_two_sided_turnover, Some(0.15));
    assert_eq!(qg_stricter.min_margin_bps, 20.0);
    assert_eq!(qg_stricter.min_rank_autocorr_1d, Some(0.90));
    assert_eq!(qg_stricter.min_rank_ic_mean, 0.030);
    assert_eq!(qg_stricter.min_rank_ic_ann_ir, 2.0);

    // tighten_quality_gate delegates to tighten_quality_gate_with_explicit with default explicit flags
    let arena_5d_baseline = ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.25),
        min_margin_bps: Some(15.0),
        min_rank_autocorr_1d: Some(0.80),
        min_rank_ic: Some(0.009),
        min_rank_ic_ann_ir: Some(1.531),
        ..Default::default()
    };
    let mut default_gate = QualityGateConfig::default();
    arena_5d_baseline.tighten_quality_gate(&mut default_gate);
    assert_eq!(default_gate.min_rank_ic_mean, 0.009);
    assert_eq!(default_gate.min_rank_ic_ann_ir, 1.531);
    assert_eq!(default_gate.max_two_sided_turnover, Some(0.25));

    // Explicit caller override equal to system default is never relaxed by looser arena baseline.
    let mut explicit_gate = QualityGateConfig::default();
    arena_5d_baseline.tighten_quality_gate_with_explicit(
        &mut explicit_gate,
        QualityGateExplicit {
            min_rank_ic_mean: true,
            min_rank_ic_ann_ir: false,
            min_ic_periods: true,
            ..Default::default()
        },
    );
    assert_eq!(explicit_gate.min_rank_ic_mean, 0.015);
    assert_eq!(explicit_gate.min_rank_ic_ann_ir, 1.531);
}
