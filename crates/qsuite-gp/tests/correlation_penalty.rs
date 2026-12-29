use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{GpFastMetrics, GpMineConfig, GpSeedMode};
use qsuite_gp::{EvalScoreInput, GpEngine};

fn candidate(index: usize, max_range_corr: f64, ir: f64) -> EvalScoreInput {
    EvalScoreInput {
        index,
        max_range_corr,
        metrics: Some(GpFastMetrics {
            coverage_ratio: 0.95,
            max_tie_ratio: 0.05,
            ic_periods: 180,
            rank_ic_mean: Some(0.02),
            rank_ic_std: Some(0.05),
            rank_ic_ann_ir: Some(ir),
            pos_subperiod_ratio: 0.75,
            rank_autocorr_1d: Some(0.80),
            viable: true,
        }),
    }
}

#[test]
fn only_valid_scores_with_a_reduced_multiplier_count_as_penalized() {
    for (strength, multiplier, penalized) in [(0.85, 0.49, 1), (0.0, 1.0, 0)] {
        let mut config = GpMineConfig::default();
        config.seed.mode = GpSeedMode::Random;
        config.evolution.population_size = 12;
        config.evolution.generations = 2;
        config.evolution.elitism_count = 2;
        config.quality_gate.auto_flip_sign = false;
        config.fitness.corr_threshold = 0.50;
        config.fitness.corr_penalty = strength;
        config.fitness.size_penalty = 0.0;
        let (mut engine, _) = GpEngine::new(MarketDomain::CnA, config, &[], []).unwrap();

        // The last candidate passes the worker's initial checks but fails the sign gate.
        let scores = [
            candidate(0, 0.80, 1.0),
            candidate(1, 0.50, 1.0),
            candidate(2, 0.49, 1.0),
            candidate(3, 0.95, -1.0),
        ];
        let first = engine.apply_generation_scores(&scores, 0).unwrap();
        assert_eq!(first.summary.viable_count, 3);
        assert_eq!(first.penalized, penalized);
        assert_eq!(first.summary.best_fitness, Some(1.0));

        let last = engine.apply_generation_scores(&scores[..1], 0).unwrap();
        assert!(last.finished);
        assert_eq!(last.penalized, penalized);
        assert!((last.summary.best_fitness.unwrap() - multiplier).abs() < 1e-12);
    }
}
