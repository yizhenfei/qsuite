use super::{model_tests::gru_source, scope_universe_tests::two_indices, *};
use crate::gate::{QualityFailure, evaluate_quality_gate};
use qsuite_factor_types::combine::PredictScope;

#[test]
fn gru_scope_projects_before_alignment_and_gates_on_requested_predictions() {
    let fixture = two_indices();
    let (base, bytes) = gru_source(&fixture);
    let model = |scope| {
        let mut source = base.clone();
        let WireFactorSource::Gru {
            train_universe,
            gru_config,
            ..
        } = &mut source
        else {
            unreachable!()
        };
        *train_universe = "000300.SH".parse().unwrap();
        gru_config.scope_universe = Some("000300.SH".into());
        gru_config.predict_scope = Some(scope);
        source
    };
    let evaluate = |source: WireFactorSource, target: &str| {
        let mut eval = EvalConfig::new(fixture.dates[25]);
        eval.end = Some(fixture.dates[46]);
        eval.universe = target.parse().unwrap();
        eval.benchmark = Some("000300.SH".parse().unwrap());
        eval.min_list_days = 0;
        eval.neutralize = Some(qsuite_eval::NeutralizeMode::None);
        let req = EvalGruRequest {
            eval,
            fp: Default::default(),
            task: GruEvalTask::Evaluate(Box::new(source)),
            blobs: bytes.clone(),
        };
        let mut data = DataEngine::new(fixture.store.clone());
        let result = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
            session.eval_gru(req, &AtomicBool::new(false)).unwrap()
        });
        let EvalGruResponse::Evaluated(report) = result else {
            panic!("expected evaluation")
        };
        assert_eq!(report.config.universe, target);
        report
    };
    let report = evaluate(model(PredictScope::Filtered), "all-stock");
    let coverage = report.scope_coverage.as_ref().unwrap();
    // On the first day back after a suspension one sequence is still incomplete.
    assert_eq!(
        coverage
            .daily
            .iter()
            .map(|d| d.prediction_count - d.signal_count)
            .sum::<usize>(),
        1
    );
    assert!(coverage.prediction_ratio.unwrap() > 0.95);
    assert!(coverage.universe_ratio.unwrap() < 0.6);
    let verdict = evaluate_quality_gate(&report, 12.0, &Default::default());
    assert_eq!(Some(verdict.coverage_ratio), coverage.prediction_ratio);
    assert!(!verdict.failures.contains(&QualityFailure::LowCoverage));
    // The host index has no constituents in common with the training index.
    let host = evaluate(model(PredictScope::Filtered), "000905.SH");
    assert!(host.daily.iter().all(|d| d.pool_count == 0));
    assert_eq!(
        host.scope_coverage.unwrap().universe_ratio,
        coverage.universe_ratio
    );
    let all = evaluate(model(PredictScope::All), "000905.SH");
    assert!(all.daily.iter().any(|d| d.pool_count == 6));
    let coverage = all.scope_coverage.unwrap();
    assert_eq!(coverage.prediction_ratio, coverage.universe_ratio);
    assert!(coverage.daily.iter().any(|d| d.signal_count == 12));

    let cache = Arc::default();
    for scope in [PredictScope::Filtered, PredictScope::All] {
        let source = model(scope);
        let (signals, status, _) = fixture.resolve(&cache, &source, &bytes, (25, 46)).unwrap();
        assert_eq!(status, CacheOrigin::Miss);
        assert_eq!(
            signals.slice_on(fixture.dates[34]).len(),
            if scope == PredictScope::All { 12 } else { 6 }
        );
        fixture.check_hot(&cache, &source, &bytes, (25, 46));
    }
}
