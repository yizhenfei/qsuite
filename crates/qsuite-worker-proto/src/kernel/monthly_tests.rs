use super::*;
use crate::gate::{QualityFailure, evaluate_quality_gate};
use qsuite_eval::{NeutralizeMode, UniverseSpec, monthly_breakdown};

#[test]
fn trimmed_import_and_flipped_candidate_use_the_same_calendar_month() {
    let (_dir, mut data) = curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;
    let gate = QualityGateConfig {
        min_ic_periods: None,
        min_positive_year_ratio: None,
        max_single_year_pnl_share: None,
        max_single_month_pnl_share: Some(0.8),
        ..Default::default()
    };
    let stop = AtomicBool::new(false);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(1), |session| {
        let mut candidates = session
            .eval_candidates(
                EvalCandidatesBatch {
                    eval: eval.clone(),
                    fp: Default::default(),
                    quality_gate: gate.clone(),
                    warmup_days: 0,
                    probe: false,
                    extra_fields: vec![],
                    items: vec![EvalCandidateItem {
                        key_id: 1,
                        candidate_index: 0,
                        expr_toml: "[steps]\noutput = '-close'".into(),
                        unflipped_toml: None,
                    }],
                },
                &stop,
                None,
            )
            .unwrap();
        let candidate = candidates.items.pop().unwrap();
        assert!(candidate.unflipped_toml.is_some());
        let evaluated = candidate.evaluation.unwrap().unwrap();
        assert_eq!(
            evaluated.report.monthly_breakdown,
            monthly_breakdown(&evaluated.report.daily)
        );
        assert_eq!(evaluated.verdict.max_single_month_pnl_share, Some(1.0));
        assert!(
            evaluated
                .verdict
                .failures
                .contains(&QualityFailure::SingleMonthConcentration)
        );
        assert!(
            !evaluated
                .verdict
                .failures
                .contains(&QualityFailure::InsufficientPeriods)
        );

        let mut seeds = session
            .eval_seeds(
                EvalSeedBatch {
                    omit_series: true,
                    eval,
                    fp: Default::default(),
                    warmup_days: 0,
                    items: vec![EvalSeedItem {
                        factor_id: 1,
                        expr_toml: candidate.expr_toml,
                        need_eval: true,
                        need_fingerprint: false,
                    }],
                },
                &stop,
                None,
            )
            .unwrap();
        let report = seeds.items.pop().unwrap().report.unwrap();
        assert!(report.daily.is_empty());
        assert_eq!(report.monthly_breakdown, evaluated.report.monthly_breakdown);
        assert_eq!(
            evaluate_quality_gate(&report, evaluated.universe_avg, &gate).failures,
            evaluated.verdict.failures,
        );
    });
}
