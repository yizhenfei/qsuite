use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{GpFastMetrics, GpMineConfig, GpSeedMode};
use qsuite_gp::{EvalScoreInput, GpEngine};

#[test]
fn failed_style_candidates_cannot_be_parents_even_with_auto_flip() {
    let mut cfg = GpMineConfig::default();
    cfg.seed.mode = GpSeedMode::Random;
    cfg.style_gate.max_abs_corr_size = Some(0.2);
    cfg.evolution.population_size = 24;
    cfg.evolution.elitism_count = 2;
    cfg.evolution.generations = 2;
    assert!(cfg.quality_gate.auto_flip_sign);
    let (engine, _) = GpEngine::new(MarketDomain::CnA, cfg.clone(), &[], []).unwrap();
    let mut state = engine.snapshot_checkpoint();
    // Tag every original candidate so that a surviving mutation or crossover is observable.
    let scores: Vec<_> = state
        .pending_population
        .iter_mut()
        .enumerate()
        .map(|(index, item)| {
            item.ancestors = vec![index as i64 + 1];
            EvalScoreInput {
                index,
                max_range_corr: 0.,
                metrics: Some(GpFastMetrics {
                    coverage_ratio: 1.,
                    max_tie_ratio: 0.,
                    ic_periods: 300,
                    rank_ic_mean: Some(0.04),
                    rank_ic_std: Some(0.1),
                    rank_ic_ann_ir: Some(2.),
                    pos_subperiod_ratio: 1.,
                    rank_autocorr_1d: Some(0.9),
                    viable: false,
                }),
            }
        })
        .collect();
    assert!(!scores.is_empty());
    let mut resumed = GpEngine::from_checkpoint(MarketDomain::CnA, cfg, state).unwrap();
    let step = resumed.apply_generation_scores(&scores, 1).unwrap();
    assert_eq!(step.summary.viable_count, 0);
    assert!(resumed.hall_of_fame().is_empty());
    let next = step.next_population.unwrap();
    assert!(!next.is_empty());
    assert!(
        next.iter()
            .all(|individual| individual.ancestors.is_empty())
    );
}
