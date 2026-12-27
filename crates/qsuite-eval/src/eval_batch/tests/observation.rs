use super::*;
use qsuite_factor::{RankObservation, evaluate_on_panel_for_rows, evaluate_rows_observed};

#[test]
fn rank_probe_counts_only_actual_calls_and_keeps_all_bits() {
    let (view, _) = fixture();
    let panel = view.panel();
    let mask = view.mask();
    let rows: Vec<_> = (0..panel.rows()).map(|i| i % 5 == 0).collect();
    let mut found = false;
    for (expr, eligible) in [
        ("ts_rank(close,2)", 1),
        ("ts_mean(ts_rank(close,2),2)", 0),
        ("ts_rank(close,1)", 0),
        // The standalone plan emits two distinct calls. Only the left
        // branch is free of temporal consumers.
        ("ts_rank(close,2)+ts_mean(ts_rank(close,2),2)", 1),
        ("cs_rank(close)", 0),
    ] {
        let spec = checked(expr);
        let expected = evaluate_on_panel_for_rows(&spec, panel, mask, &rows).unwrap();
        let probe = RankObservation::for_screen(5);
        let actual = evaluate_rows_observed(&spec, panel, mask, &rows, Some(&probe)).unwrap();
        assert_eq!(bits(&actual), bits(&expected));
        let sample = probe.snapshot();
        assert_eq!(
            (sample.cols, sample.expressions, sample.eligible),
            (panel.cols(), 1, eligible),
            "{expr}"
        );
        assert!(sample.skippable <= sample.calls);
        if expr.contains('+') {
            assert_eq!(sample.ranks, 2);
            assert!(sample.skippable > 0 && sample.skippable < sample.calls);
        }
        if eligible == 0 {
            assert_eq!(sample.skippable, 0);
        }
        if expr == "ts_rank(close,1)" {
            assert_eq!(sample.calls, 0);
        }
        if expr == "ts_rank(close,2)" {
            assert_eq!(
                sample.calls,
                actual.iter().filter(|v| v.is_finite()).count()
            );
            found = sample.skippable > 0;
        }
    }
    assert!(found);
    assert!(
        evaluate_rows_observed(
            &checked("close"),
            panel,
            mask,
            &[],
            Some(&RankObservation::default())
        )
        .is_err()
    );
}

#[test]
fn shared_rank_is_built_once_and_all_consumers_count() {
    let (view, _) = fixture();
    let specs = [
        checked("ts_rank(close,2)"),
        checked("ts_mean(ts_rank(close,2),2)"),
    ];
    let rows = vec![false; view.panel.rows()];
    let plan = SharedExpressions::new(view.clone(), &specs, usize::MAX).unwrap();
    let probe = RankObservation::for_screen(5);
    std::thread::scope(|s| {
        for spec in &specs {
            s.spawn(|| {
                let actual = plan
                    .evaluate_rows_observed(spec, &rows, Some(&probe))
                    .unwrap();
                assert_eq!(
                    bits(&actual),
                    bits(&plan.evaluate_for_rows(spec, &rows).unwrap())
                );
            });
        }
    });
    let sample = probe.snapshot();
    assert_eq!(
        (
            sample.expressions,
            sample.with_rank,
            sample.ranks,
            sample.eligible,
            sample.skippable
        ),
        (2, 2, 1, 0, 0)
    );
}

#[test]
fn eligibility_uses_the_real_dag_shape_and_screen_horizon() {
    let (view, _) = fixture();
    let mut panel = view.panel().clone();
    let mask = view.mask();
    let rows = (0..panel.rows()).map(|i| i >= 3).collect::<Vec<_>>();
    panel.loaded.numeric.insert(
        qsuite_factor::BuiltinField::BenchClose,
        ColumnBuffer::contiguous(vec![1.0; panel.rows()], 1),
    );
    for (steps, g, eligible) in [
        ("x='ts_rank(close,20)'\noutput='x+x'", 5, 0),
        ("x='ts_rank(close,2)'\noutput='x+x'", 5, 0),
        ("output='ts_rank(bench_close,2)+cs_rank(close)'", 5, 0),
        ("output='ts_rank(ts_sma(close,2,1),2)'", 5, 0),
        ("output='ts_rank(close,2)'", 1, 0),
        ("output='ts_rank(close,2)'", 5, 1),
    ] {
        let spec =
            check_factor(&FactorSpec::parse_toml(&format!("[steps]\n{steps}")).unwrap()).unwrap();
        let expected = evaluate_on_panel_for_rows(&spec, &panel, mask, &rows).unwrap();
        let probe = RankObservation::for_screen(g);
        let actual = evaluate_rows_observed(&spec, &panel, mask, &rows, Some(&probe)).unwrap();
        assert_eq!(bits(&actual), bits(&expected), "{steps}");
        let stats = probe.snapshot();
        assert_eq!(
            (stats.ranks, stats.eligible),
            (1, eligible),
            "{steps}, g={g}"
        );
        assert_eq!(stats.beneficiaries, eligible, "{steps}");
        assert_eq!(stats.skippable > 0, eligible == 1, "{steps}");
    }
}
