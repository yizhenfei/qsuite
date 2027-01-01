use super::*;
use FactorSetPriority::*;

fn screen() -> Top5Screen {
    Top5Screen {
        factor_id: 42,
        expr_hash: "expr".into(),
        ir: Some(1.3),
        ann_excess: Some(-0.25),
        one_sided_turnover: Some(0.41),
    }
}

#[test]
fn every_supported_period_uses_the_matching_metric_only() {
    let item = screen();
    for (field, horizon, priorities) in [
        (
            "min_top5_ir",
            1,
            [Top5AnnExcess, Top5Ir, Top5OneSidedTurnover],
        ),
        (
            "min_top5_ir_5d",
            5,
            [Top5AnnExcess5d, Top5Ir5d, Top5OneSidedTurnover5d],
        ),
        (
            "min_top5_ir_10d",
            10,
            [Top5AnnExcess10d, Top5Ir10d, Top5OneSidedTurnover10d],
        ),
        (
            "min_top5_ir_20d",
            20,
            [Top5AnnExcess20d, Top5Ir20d, Top5OneSidedTurnover20d],
        ),
    ] {
        let mut spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
            (field): 1.0, "max_factors": 3
        }))
        .unwrap();
        for (priority, expected) in priorities.into_iter().zip([-0.25, 1.3, 0.41]) {
            spec.sort_by = priority;
            let gate = Gate::for_spec(&spec, 242., 0.).unwrap();
            let mut bounds = HashMap::new();
            assert_eq!(gate.horizon, horizon);
            assert!(gate.accepts(&item, &mut bounds));
            let bound = bounds[&42];
            assert!(
                bound > expected && bound - expected < 1e-12,
                "{priority:?} {bound}"
            );
        }
    }
}

#[test]
fn net_bound_covers_cancellation_and_missing_scores_remain_mandatory() {
    for (priority, horizon) in [(NetTop5Excess5d, 5), (NetTop5Excess10d, 10)] {
        let mut spec = FactorSetFilterSpec {
            max_factors: Some(3),
            sort_by: priority,
            round_trip_cost_bps: Some(200.),
            ..Default::default()
        };
        spec.research.min_top5_ir_5d = (horizon == 5).then_some(1.);
        spec.research.min_top5_ir_10d = (horizon == 10).then_some(1.);
        let gate = Gate::for_spec(&spec, 365. * 24., 10.).unwrap();
        let mut item = screen();
        let turnover = item.one_sided_turnover.unwrap();
        let gross = turnover * (gate.ann / horizon as f64) * 0.02;
        item.ann_excess = Some(gross);
        let mut bounds = HashMap::new();
        assert!(gate.accepts(&item, &mut bounds));
        let upper = bounds[&42];
        let after_rounding = net_head_excess(
            Some(gross.next_up()),
            Some(turnover.next_down()),
            horizon,
            200.,
            gate.ann,
        )
        .unwrap();
        assert!(upper > after_rounding && upper < 1e-11 && after_rounding > 0.);
        bounds.clear();
        item.one_sided_turnover = None;
        assert!(gate.accepts(&item, &mut bounds));
        assert!(bounds.is_empty());
        item.one_sided_turnover = Some(0.);
        item.ann_excess = Some(f64::MAX);
        assert!(gate.accepts(&item, &mut bounds));
        assert!(bounds.is_empty());
        item.ir = None;
        assert!(!gate.accepts(&item, &mut bounds));
        assert!(bounds.is_empty());
    }
}
