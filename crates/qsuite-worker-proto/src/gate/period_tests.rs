use super::*;
use qsuite_eval::{
    DailyEvalRow, QuantileBucketMetrics, QuantileSummary, YearlyMetrics, monthly_breakdown,
};

fn report() -> FactorEvalReport {
    let mut report = ts_gate_tests::sample_cross_sectional_report();
    report.rank_ic.periods = 3;
    report.rank_ic.mean = Some(0.05);
    report.rank_ic.annualized_ir = Some(2.0);
    report.rank_ic.t_stat = Some(3.0);
    report.portfolio.avg_pool_count = 100.0;
    report.portfolio.ir = Some(1.0);
    report.portfolio.fitness = Some(1.0);
    report.portfolio.two_sided_turnover = Some(1.0);
    report.portfolio.margin_bps = Some(3.0);
    report.portfolio.excess_pnl = 6.0;
    report.yearly_breakdown.push(YearlyMetrics {
        year: 2024,
        trading_days: 3,
        metrics: report.portfolio.clone(),
    });
    report.quantiles = Some(QuantileSummary {
        buckets: std::array::from_fn(|_| QuantileBucketMetrics {
            label: String::new(),
            ann_excess_return: 0.0,
            ir: None,
        }),
        top_bottom_spread_ann: 0.0,
        monotonicity: Some(1.0),
    });
    report
}

fn daily(date: &str, excess_pnl: f64) -> DailyEvalRow {
    DailyEvalRow {
        date: date.parse().unwrap(),
        excess_pnl,
        cum_excess_pnl: 0.0,
        raw_pnl: 0.0,
        one_sided_turnover: 0.0,
        two_sided_turnover: 0.0,
        long_count: 0,
        pool_count: 0,
    }
}

fn short_window() -> QualityGateConfig {
    QualityGateConfig {
        min_ic_periods: None,
        min_positive_year_ratio: None,
        max_single_year_pnl_share: None,
        ..Default::default()
    }
}

#[test]
fn short_window_skips_only_disabled_checks_in_signal_and_both_verdicts() {
    let mut report = report();
    let defaults = QualityGateConfig::default();
    assert!(!passes_signal_gate(
        &report.rank_ic,
        100.0,
        100.0,
        &defaults
    ));
    assert_eq!(
        evaluate_quality_gate(&report, 100.0, &defaults).failures,
        [
            QualityFailure::InsufficientPeriods,
            QualityFailure::SinglePeriodConcentration
        ]
    );
    let short = short_window();
    assert!(passes_signal_gate(&report.rank_ic, 100.0, 100.0, &short));
    assert!(evaluate_quality_gate(&report, 100.0, &short).passed);
    let arena = ArenaAdmissionGate {
        min_ic_periods: Some(Some(4)),
        min_positive_year_ratio: Some(Some(0.5)),
        max_single_year_pnl_share: Some(Some(0.9)),
        ..Default::default()
    };
    report.yearly_breakdown.clear();
    assert_eq!(
        evaluate_arena_admission_gate(&report, 100.0, &arena).failures,
        [
            QualityFailure::InsufficientPeriods,
            QualityFailure::UnstablePeriods,
            QualityFailure::SinglePeriodConcentration,
        ]
    );
    let off = ArenaAdmissionGate {
        min_ic_periods: Some(None),
        min_positive_year_ratio: Some(None),
        max_single_year_pnl_share: Some(None),
        ..Default::default()
    };
    assert!(evaluate_arena_admission_gate(&report, 100.0, &off).passed);
    assert!(evaluate_quality_gate(&report, 100.0, &short).passed);
    report.rank_ic.mean = None;
    assert!(!passes_signal_gate(&report.rank_ic, 100.0, 100.0, &short));
    assert_eq!(
        evaluate_quality_gate(&report, 100.0, &short).failures,
        [QualityFailure::WeakRankIc]
    );
}

#[test]
fn task_rejections_respect_disabled_shared_limits_and_legacy_period_defaults() {
    let mut report = report();
    let mut legacy = QualityGateConfig::default();
    let off = ArenaAdmissionGate {
        min_ic_periods: Some(None),
        min_positive_year_ratio: Some(None),
        max_single_year_pnl_share: Some(None),
        ..Default::default()
    };
    report.yearly_breakdown.clear();
    for failure in [
        QualityFailure::InsufficientPeriods,
        QualityFailure::UnstablePeriods,
        QualityFailure::SinglePeriodConcentration,
    ] {
        let mut verdict = evaluate_quality_gate(&report, 100.0, &legacy);
        verdict.failures.retain(|f| *f == failure);
        assert_eq!(verdict.failures, [failure]);
        assert!(!is_task_only_rejection(&[], &verdict, &report, 100.0, None));
        assert!(is_task_only_rejection(
            &[],
            &verdict,
            &report,
            100.0,
            Some(&off)
        ));
    }
    report.config.ic_horizon = 5;
    report.rank_ic.periods = 40;
    legacy.min_ic_periods = Some(41);
    let verdict = evaluate_quality_gate(&report, 100.0, &legacy);
    assert!(is_task_only_rejection(&[], &verdict, &report, 100.0, None));
    let shared = ArenaAdmissionGate {
        min_ic_periods: Some(Some(41)),
        ..off
    };
    assert!(!is_task_only_rejection(
        &[],
        &verdict,
        &report,
        100.0,
        Some(&shared)
    ));
}

#[test]
fn calendar_months_sum_before_counting_and_survive_series_trimming() {
    let mut report = report();
    report.daily = vec![
        daily("2023-12-08", 8.0),
        daily("2023-12-29", -5.0),
        daily("2024-01-02", -2.0),
        daily("2024-11-08", 0.0),
        daily("2024-12-02", 1.0),
    ];
    let mut limits = QualityGateConfig {
        min_positive_month_ratio: Some(0.5),
        max_single_month_pnl_share: Some(0.75),
        ..short_window()
    };
    // Historical evaluations containing only daily P&L must give identical results.
    let legacy: FactorEvalReport =
        serde_json::from_value(serde_json::to_value(&report).unwrap()).unwrap();
    let verdict = evaluate_quality_gate(&legacy, 100.0, &limits);
    assert!(verdict.passed);
    assert_eq!(verdict.positive_month_ratio, Some(0.5));
    assert_eq!(verdict.max_single_month_pnl_share, Some(0.75));
    report.monthly_breakdown = monthly_breakdown(&report.daily);
    assert_eq!(
        report
            .monthly_breakdown
            .iter()
            .map(|m| (m.year, m.month, m.excess_pnl))
            .collect::<Vec<_>>(),
        [
            (2023, 12, 3.0),
            (2024, 1, -2.0),
            (2024, 11, 0.0),
            (2024, 12, 1.0)
        ]
    );
    report.daily.clear();
    let trimmed = evaluate_quality_gate(&report, 100.0, &limits);
    assert_eq!(
        serde_json::to_value(&verdict).unwrap(),
        serde_json::to_value(&trimmed).unwrap()
    );

    limits.min_positive_month_ratio = Some(0.51);
    assert_eq!(
        evaluate_quality_gate(&report, 100.0, &limits).failures,
        [QualityFailure::UnstableMonths]
    );
    limits.max_single_month_pnl_share = Some(0.74);
    let rejected = evaluate_quality_gate(&report, 100.0, &limits);
    let arena = ArenaAdmissionGate {
        min_positive_month_ratio: Some(limits.min_positive_month_ratio),
        max_single_month_pnl_share: Some(limits.max_single_month_pnl_share),
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(evaluate_arena_admission_gate(&report, 100.0, &arena)).unwrap(),
        serde_json::to_value(&rejected).unwrap()
    );
    let detail = serde_json::to_value(&rejected).unwrap();
    assert_eq!(
        detail["failures"],
        serde_json::json!(["unstable_months", "single_month_concentration"])
    );
    assert_eq!(detail["positive_month_ratio"], 0.5);
    assert_eq!(detail["max_single_month_pnl_share"], 0.75);
    limits.min_positive_month_ratio = None;
    assert_eq!(
        evaluate_quality_gate(&report, 100.0, &limits).failures,
        [QualityFailure::SingleMonthConcentration]
    );
}

#[test]
fn enabled_monthly_thresholds_reject_missing_invalid_or_nonpositive_months() {
    let mut legacy = serde_json::to_value(report()).unwrap();
    let fields = legacy.as_object_mut().unwrap();
    fields.remove("daily");
    fields.remove("ic_series");
    let mut report: FactorEvalReport = serde_json::from_value(legacy).unwrap();
    assert!(report.daily.is_empty() && report.monthly_breakdown.is_empty());
    let limits = QualityGateConfig {
        min_positive_month_ratio: Some(0.0),
        max_single_month_pnl_share: Some(1.0),
        ..short_window()
    };
    for (rows, ratio) in [
        (vec![], None),
        (vec![daily("2024-01-08", f64::NAN)], None),
        (
            vec![daily("2024-01-08", 0.0), daily("2024-02-08", -1.0)],
            Some(0.0),
        ),
    ] {
        report.daily = rows;
        let verdict = evaluate_quality_gate(&report, 100.0, &limits);
        assert_eq!(
            verdict.failures,
            [
                QualityFailure::UnstableMonths,
                QualityFailure::SingleMonthConcentration
            ]
        );
        assert_eq!(verdict.positive_month_ratio, ratio);
        assert_eq!(verdict.max_single_month_pnl_share, None);
        assert!(evaluate_quality_gate(&report, 100.0, &short_window()).passed);
    }
    let legacy: QualityVerdict = serde_json::from_value(serde_json::json!({
        "passed": true, "coverage_ratio": 1.0, "positive_period_ratio": 0.6,
        "max_single_period_share": 0.4, "failures": []
    }))
    .unwrap();
    assert_eq!(legacy.positive_month_ratio, None);
    assert_eq!(legacy.max_single_month_pnl_share, None);
}
