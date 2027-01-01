use super::*;
use rolling_select::SelectionStep;

fn signed(a: i64, b: i64) -> Option<f64> {
    match (a * 13 + b * 17) % 41 {
        1 | 3 => Some(-0.7),
        4 => None,
        11 => Some(0.55),
        _ => Some(0.05),
    }
}

// Reveal challengers in small batches while all incumbents, explicit includes
// and a few arbitrary low cached members are available from the start.
fn incremental(
    full: &Selection<'_>,
    step: usize,
    restore: bool,
) -> (Vec<i64>, Vec<FieldGroupQuotaShortfall>) {
    let prep = PrepareSeedEvalOutput {
        eval: EvalConfig::new("2024-01-02".parse().unwrap()),
        resolved_end: "2024-01-02".parse().unwrap(),
        eval_config_hash: "window".into(),
        panel_scope: "scope".into(),
        fp_config_hash: String::new(),
        calendar_dates: vec![],
    };
    let exprs = full.ranked.iter().map(|i| (i.factor_id, "close")).collect();
    let mut backend = Pairs::new(signed);
    let mut continuation = None;
    let mut end = 0;
    loop {
        let known: Vec<_> = full
            .ranked
            .iter()
            .enumerate()
            .filter(|(i, r)| {
                *i < end
                    || full.previous.contains(&r.factor_id)
                    || full.spec.include_ids.contains(&r.factor_id)
                    || r.factor_id % 11 == 0
            })
            .map(|(_, r)| r.clone())
            .collect();
        let selection = Selection {
            ranked: &known,
            ..*full
        };
        let partial = (end < full.ranked.len()).then_some(end);
        let mut saved = None;
        let mut compare = |wave: &[i64], kept: &[i64], limit| {
            rolling_corr::compare_wave(&mut backend, &prep, &exprs, wave, kept, limit, None)
        };
        let mut step_result = selection
            .select_prefix(
                partial,
                None,
                continuation.take(),
                &mut compare,
                |p, ids| {
                    if partial.is_some() {
                        assert_ne!(p.phase, RollingPhase::Backfill);
                    }
                    saved = Some((p.clone(), ids.to_vec()));
                    Ok(())
                },
            )
            .unwrap();
        if restore && let Some((cursor, selected)) = saved {
            step_result = selection
                .select_prefix(
                    partial,
                    Some((&cursor, &selected)),
                    None,
                    &mut compare,
                    |_, _| Ok(()),
                )
                .unwrap();
        }
        match step_result {
            SelectionStep::Complete(ids, gaps) => return (ids, gaps),
            SelectionStep::Extend(more) => {
                assert!(end < full.ranked.len());
                continuation = Some(more);
                end = (end + step).min(full.ranked.len());
            }
        }
    }
}

#[test]
fn varying_boundaries_match_full_selection_with_retention_multilabel_reserves_and_backfill() {
    let previous = [6, 14, 23, 34, 42, 55, 60, 68, 72, 78];
    for use_quota in [false, true] {
        for corr in [None, Some(0.55)] {
            let mut cfg = dual_spec();
            cfg.max_factors = Some(16);
            cfg.max_abs_rank_corr = corr;
            cfg.include_ids = vec![77, 78];
            cfg.exclude_ids = vec![6, 12];
            if use_quota {
                cfg.field_group_quotas.insert(
                    FieldGroup::Fundamental,
                    FieldGroupQuota {
                        min: Some(5),
                        ..Default::default()
                    },
                );
                cfg.field_group_quotas.insert(
                    FieldGroup::Intraday,
                    FieldGroupQuota {
                        min: Some(4),
                        ..Default::default()
                    },
                );
                cfg.field_group_quotas.insert(
                    FieldGroup::Ohlcv,
                    FieldGroupQuota {
                        max: Some(10),
                        ..Default::default()
                    },
                );
            }
            let ranked: Vec<_> = (1..=78)
                .map(|id| {
                    let mut item = mk_item(id, 0.25);
                    fill_challenger_pass(&mut item);
                    if id % 6 == 0 {
                        item.research.top5_ir_5d = Some(1.5);
                    }
                    if id % 7 == 0 {
                        item.research.custom_head_ann_excess = Some(-0.01);
                    }
                    item.field_groups = match id {
                        29 | 46 => vec![FieldGroup::Fundamental, FieldGroup::Intraday],
                        61 => vec![FieldGroup::Fundamental],
                        _ if id % 5 == 0 => vec![FieldGroup::Intraday],
                        _ if id % 3 == 0 => vec![FieldGroup::FlowMargin],
                        _ => vec![FieldGroup::Ohlcv],
                    };
                    item
                })
                .collect();
            let selection = Selection {
                spec: &cfg,
                rolling: cfg.rolling.as_ref().unwrap(),
                ann: 242.,
                study_fee_bps: 0.,
                previous: &previous,
                ranked: &ranked,
            };
            let reference = incremental_full(&selection);
            assert_eq!(reference.0.len(), 16);
            assert_eq!(!reference.1.is_empty(), use_quota);
            for batch in [1, 7, 16, 23, 32, 64] {
                for restore in [false, true] {
                    assert_eq!(
                        incremental(&selection, batch, restore),
                        reference,
                        "step={batch} corr={corr:?} quota={use_quota} restore={restore}"
                    );
                }
            }
        }
    }
}

fn incremental_full(selection: &Selection<'_>) -> (Vec<i64>, Vec<FieldGroupQuotaShortfall>) {
    let mut backend = Pairs::new(signed);
    let ids = backend.select(selection, None, |_, _| Ok(())).unwrap();
    let groups = selection
        .ranked
        .iter()
        .map(|r| (r.factor_id, r.field_groups.as_slice()))
        .collect();
    let gaps = quota::rebuild_tracker_for_ids(selection.spec, &ids, &groups)
        .unwrap()
        .shortfalls();
    (ids, gaps)
}
