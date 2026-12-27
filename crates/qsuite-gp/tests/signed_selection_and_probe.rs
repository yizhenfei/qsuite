#![expect(
    clippy::float_arithmetic,
    reason = "synthetic RankIC and fitness test fixtures use floating-point arithmetic"
)]

use qsuite_core::MarketDomain;
use qsuite_factor_types::gate::{QualityGateConfig, WindowProbeConfig};
use qsuite_factor_types::gp::{
    GpEvolutionConfig, GpFastMetrics, GpFitnessConfig, GpMineConfig, GpSeedConfig, GpSeedMode,
    GpSplitConfig,
};
use qsuite_gp::{
    EvalScoreInput, GpEngine, GpProbeSample, check_evo_val_gate_with_sign,
    compute_evo_fitness_with_sign, select_best_gp_probe_window, should_trigger_gp_window_probe,
};
use std::collections::BTreeSet;

fn metrics_with_ir(ir: f64) -> GpFastMetrics {
    GpFastMetrics {
        coverage_ratio: 0.95,
        max_tie_ratio: 0.05,
        ic_periods: 180,
        rank_ic_mean: Some(ir * 0.02),
        rank_ic_std: Some(0.05),
        rank_ic_ann_ir: Some(ir),
        pos_subperiod_ratio: 0.75,
        rank_autocorr_1d: Some(0.80),
        viable: true,
    }
}

#[test]
fn auto_flip_sign_controls_fitness_hof_elitism_and_parent_selection() {
    let fit_cfg = GpFitnessConfig::default();
    let neg_strong = metrics_with_ir(-7.234);
    let pos_modest = metrics_with_ir(1.5);
    let zero_ir = metrics_with_ir(0.0);

    // 1. Fitness comparison: auto_flip_sign = false rejects <= 0; true keeps |train_icir|.
    assert_eq!(
        compute_evo_fitness_with_sign(&neg_strong, 6, 0.0, &fit_cfg, false),
        None
    );
    assert_eq!(
        compute_evo_fitness_with_sign(&zero_ir, 6, 0.0, &fit_cfg, false),
        None
    );
    let pos_fit_false = compute_evo_fitness_with_sign(&pos_modest, 6, 0.0, &fit_cfg, false)
        .expect("positive ICIR must be viable under auto_flip_sign=false");
    let neg_fit_true = compute_evo_fitness_with_sign(&neg_strong, 6, 0.0, &fit_cfg, true)
        .expect("negative ICIR must remain viable under auto_flip_sign=true");
    let pos_fit_true = compute_evo_fitness_with_sign(&pos_modest, 6, 0.0, &fit_cfg, true).unwrap();
    assert!((pos_fit_false - pos_fit_true).abs() < 1e-12);
    assert!(neg_fit_true > pos_fit_true);

    // 2. GpEngine evolution: under auto_flip_sign=false, -7.234 never enters HoF or elitism
    //    and never participates in parent selection; under true, -7.234 takes HoF #0.
    let run_engine = |auto_flip_sign: bool| {
        let mut cfg = GpMineConfig {
            seed: GpSeedConfig {
                mode: GpSeedMode::Random,
                ..Default::default()
            },
            evolution: GpEvolutionConfig {
                population_size: 12,
                generations: 3,
                rng_seed: 77,
                elitism_count: 3,
                tournament_size: 2,
                max_accepted: 5,
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.quality_gate.auto_flip_sign = auto_flip_sign;
        let (mut engine, initial_pop) = GpEngine::new(MarketDomain::CnA, cfg, &[], []).unwrap();
        assert!(initial_pop.len() >= 2);
        let neg_hashes: BTreeSet<String> = initial_pop[1..]
            .iter()
            .map(|ind| ind.canonical_hash.clone())
            .collect();
        let pos_hash = initial_pop[0].canonical_hash.clone();

        // Index 0 has +1.5; all other individuals (1..len) have -7.234.
        let scores: Vec<EvalScoreInput> = (0..initial_pop.len())
            .map(|i| EvalScoreInput {
                index: i,
                metrics: Some(if i == 0 {
                    metrics_with_ir(1.5)
                } else {
                    metrics_with_ir(-7.234)
                }),
                max_range_corr: 0.0,
            })
            .collect();
        let step = engine.apply_generation_scores(&scores, 10).unwrap();
        (engine, step, pos_hash, neg_hashes)
    };

    let (eng_false, step_false, pos_hash, neg_hashes) = run_engine(false);
    assert_eq!(step_false.summary.viable_count, 1);
    assert_eq!(step_false.summary.best_train_icir, Some(1.5));
    assert_eq!(eng_false.hall_of_fame().len(), 1);
    assert_eq!(
        eng_false.hall_of_fame().entries[0]
            .individual
            .canonical_hash,
        pos_hash
    );
    assert!(
        eng_false
            .hall_of_fame()
            .entries
            .iter()
            .all(|e| e.train_icir.is_some_and(|ir| ir > 0.0)),
        "auto_flip_sign=false HoF must contain only positive train_icir"
    );
    let next_pop_false = step_false.next_population.unwrap();
    // None of the -7.234 individuals may be carried over via elitism.
    for ind in &next_pop_false {
        assert!(
            !neg_hashes.contains(&ind.canonical_hash),
            "negative individual must not survive elitism under auto_flip_sign=false"
        );
    }
    assert!(
        next_pop_false
            .iter()
            .any(|ind| ind.canonical_hash == pos_hash),
        "positive elite must be preserved by elitism"
    );

    let (eng_true, step_true, _pos_hash_t, _neg_hashes_t) = run_engine(true);
    assert_eq!(step_true.summary.best_train_icir, Some(-7.234));
    assert_eq!(eng_true.hall_of_fame().entries[0].train_icir, Some(-7.234));

    // 3. All-negative generation under auto_flip_sign=false falls back cleanly to immigration.
    let mut cfg_all_neg = GpMineConfig {
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            ..Default::default()
        },
        evolution: GpEvolutionConfig {
            population_size: 10,
            generations: 2,
            rng_seed: 19,
            elitism_count: 2,
            tournament_size: 2,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg_all_neg.quality_gate.auto_flip_sign = false;
    let (mut eng_neg, pop_neg) = GpEngine::new(MarketDomain::CnA, cfg_all_neg, &[], []).unwrap();
    let neg_scores: Vec<EvalScoreInput> = (0..pop_neg.len())
        .map(|i| EvalScoreInput {
            index: i,
            metrics: Some(metrics_with_ir(-7.234)),
            max_range_corr: 0.0,
        })
        .collect();
    let neg_step = eng_neg.apply_generation_scores(&neg_scores, 5).unwrap();
    assert_eq!(neg_step.summary.viable_count, 0);
    assert!(eng_neg.hall_of_fame().is_empty());
    assert!(neg_step.next_population.is_some_and(|p| !p.is_empty()));
}

#[test]
fn validation_split_gate_enforces_positive_sign_when_auto_flip_disabled() {
    let split = GpSplitConfig {
        evo_train_ratio: 0.70,
        min_val_icir_ratio: 0.40,
        min_val_icir: 0.50,
    };
    let train_pos = metrics_with_ir(2.0);
    let val_pos = metrics_with_ir(1.8);
    let val_neg = metrics_with_ir(-1.8);
    let train_neg = metrics_with_ir(-2.0);
    let val_weak_pos = metrics_with_ir(0.4);

    // train=+2.0, val=+1.8 passes under both modes.
    assert!(check_evo_val_gate_with_sign(&train_pos, &val_pos, &split, false).is_ok());
    assert!(check_evo_val_gate_with_sign(&train_pos, &val_pos, &split, true).is_ok());

    // train=+2.0, val=-1.8 rejected under auto_flip_sign=false (and also sign-flipped under true).
    let err_false = check_evo_val_gate_with_sign(&train_pos, &val_neg, &split, false).unwrap_err();
    assert!(err_false.contains("non-positive val"), "{err_false}");
    assert!(check_evo_val_gate_with_sign(&train_pos, &val_neg, &split, true).is_err());

    // train=-2.0, val=-1.8 rejected under auto_flip_sign=false, passes under auto_flip_sign=true.
    let err_neg_false =
        check_evo_val_gate_with_sign(&train_neg, &val_neg, &split, false).unwrap_err();
    assert!(
        err_neg_false.contains("non-positive train"),
        "{err_neg_false}"
    );
    assert!(check_evo_val_gate_with_sign(&train_neg, &val_neg, &split, true).is_ok());

    // train=+2.0, val=+0.4 rejected under both (below max(0.4 * 2.0, 0.5) = 0.8).
    assert!(check_evo_val_gate_with_sign(&train_pos, &val_weak_pos, &split, false).is_err());
    assert!(check_evo_val_gate_with_sign(&train_pos, &val_weak_pos, &split, true).is_err());
}

#[test]
fn gp_window_probe_respects_auto_flip_sign_false() {
    let probe = WindowProbeConfig::default_gp();
    let quality_no_flip = QualityGateConfig {
        auto_flip_sign: false,
        min_rank_ic_mean: 0.03,
        ..Default::default()
    };

    let mut quality_flip = quality_no_flip.clone();
    quality_flip.auto_flip_sign = true;

    // Negative IC under auto_flip_sign=false MUST short-circuit (0 probes).
    assert!(!should_trigger_gp_window_probe(
        false,
        false,
        Some(-0.05),
        &quality_no_flip,
        &probe,
    ));
    // Zero / weak IC under auto_flip_sign=false MUST short-circuit.
    assert!(!should_trigger_gp_window_probe(
        false,
        false,
        Some(0.0),
        &quality_no_flip,
        &probe,
    ));
    assert!(!should_trigger_gp_window_probe(
        false,
        false,
        Some(0.01),
        &quality_no_flip,
        &probe,
    ));
    // Positive near-miss IC under auto_flip_sign=false still triggers rescue.
    assert!(should_trigger_gp_window_probe(
        false,
        false,
        Some(0.02),
        &quality_no_flip,
        &probe,
    ));
    // Blocking failures always short-circuit.
    assert!(!should_trigger_gp_window_probe(
        false,
        true,
        Some(0.05),
        &quality_no_flip,
        &probe,
    ));
    // Under auto_flip_sign=true, negative near-miss IC still triggers rescue.
    assert!(should_trigger_gp_window_probe(
        false,
        false,
        Some(-0.05),
        &quality_flip,
        &probe,
    ));

    // select_best_gp_probe_window must never choose a negative-IC probe under auto_flip_sign=false.
    let no_neighbor = WindowProbeConfig {
        enabled: true,
        grid: vec![5, 20, 60],
        require_neighbor_support: false,
    };
    let samples = vec![
        GpProbeSample {
            window: 5,
            raw_rank_ic_mean: 0.02,
            passed: false,
            fitness: 0.0,
            two_sided_turnover: 0.5,
        },
        GpProbeSample {
            window: 20,
            raw_rank_ic_mean: -0.05,
            passed: true,
            fitness: 9.0,
            two_sided_turnover: 0.2,
        },
        GpProbeSample {
            window: 60,
            raw_rank_ic_mean: 0.04,
            passed: true,
            fitness: 2.0,
            two_sided_turnover: 0.3,
        },
    ];
    assert_eq!(
        select_best_gp_probe_window(&samples, 5, &quality_no_flip, &no_neighbor),
        Some(60)
    );
    assert_eq!(
        select_best_gp_probe_window(&samples, 5, &quality_flip, &no_neighbor),
        Some(20)
    );
}
