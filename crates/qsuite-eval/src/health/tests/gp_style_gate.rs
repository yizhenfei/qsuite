use super::*;
use crate::{ComputePool, EvalBatch};
use qsuite_factor::{
    BuiltinField::{AdjClose, CircCap},
    FactorSpec,
};
use qsuite_factor_types::gate::StyleGateConfig;
use std::sync::Arc;

#[test]
fn gp_training_checks_signed_report_exposures_before_fingerprinting() {
    let (n, width) = (25, 36);
    let (mut view, cfg) = fixture(n, width);
    let cells = (n + 2) * width;
    view.panel.asset_ids.resize(width, String::new());
    view.panel.adj_factor = ColumnBuffer::contiguous(vec![1.; cells], width);
    let groups = ColumnBuffer::contiguous(vec![qsuite_factor::MISSING_GROUP; cells], width);
    view.panel.sector_group = groups.clone();
    view.panel.industry_group = groups.clone();
    view.panel.subindustry_group = groups;
    let row: Vec<_> = (1..=width).map(|i| i as f64).collect();
    view.panel
        .loaded
        .numeric
        .insert(CircCap, ColumnBuffer::contiguous(row.repeat(n + 2), width));
    let mut prices = vec![100.; (n + 2) * width];
    for (i, v) in prices[20 * width..21 * width].iter_mut().enumerate() {
        *v += i as f64;
    }
    view.panel
        .loaded
        .numeric
        .insert(AdjClose, ColumnBuffer::contiguous(prices, width));
    // Most observations order returns opposite to size. Other days prevent zero IC variance.
    for d in 0..n {
        for i in 0..width {
            let delta = if d % 5 == 0 { 0.001 } else { -0.001 };
            view.prices[d + 1][i] = view.prices[d][i] * (1. + delta * i as f64);
        }
    }
    let batch = EvalBatch::new(&ComputePool::new(1), Arc::new(view), cfg, 1);
    let spec = FactorSpec::parse_toml("[steps]\noutput='cs_rank(circ_cap)'").unwrap();
    let run = |gate: StyleGateConfig, flip| {
        batch
            .evaluate_gp_fast(&spec, 4, 0., 1., 1, -1., &gate, flip)
            .unwrap()
            .0
    };
    let baseline = run(Default::default(), true);
    assert!(
        baseline.viable && baseline.rank_ic_ann_ir.unwrap() < 0.,
        "{baseline:?}"
    );
    let full = batch
        .evaluate_with_signal_and_timing(&spec)
        .unwrap()
        .0
        .research
        .unwrap();
    assert!(full.corr_size.unwrap() > 0.99 && full.corr_vol.unwrap() > 0.99);
    let negative = StyleGateConfig {
        max_corr_size: Some(-0.99),
        max_corr_vol: Some(-0.99),
        ..Default::default()
    };
    assert_eq!(run(negative, true), baseline);
    assert!(!run(negative, false).viable);
    assert!(
        !run(
            StyleGateConfig {
                max_abs_corr_vol: Some(0.1),
                ..Default::default()
            },
            true
        )
        .viable
    );
    assert!(
        !run(
            StyleGateConfig {
                max_abs_corr_size: Some(0.1),
                ..Default::default()
            },
            true
        )
        .viable
    );
}
