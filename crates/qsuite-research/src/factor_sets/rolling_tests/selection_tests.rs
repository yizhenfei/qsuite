use super::*;
mod prefix_tests;
use rolling_select::{Selection, changes};

type Correlation = fn(i64, i64) -> Option<f64>;

#[derive(Clone)]
struct Pairs {
    value: Correlation,
    invalid_expr: Option<i64>,
    comparisons: usize,
    requests: usize,
    largest: usize,
}

impl KernelBackend for Pairs {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let ComputeRequest::EvalGru(EvalGruRequest {
            task: GruEvalTask::CorrMatrix { queries, targets },
            ..
        }) = req
        else {
            panic!()
        };
        assert!((1..=8).contains(&queries.len()));
        assert!(targets.len() <= 16);
        self.requests += 1;
        self.largest = self.largest.max(queries.len() + targets.len());
        if queries
            .iter()
            .chain(&targets)
            .any(|(id, _)| Some(*id) == self.invalid_expr)
        {
            return Err(ProtoError::Parse("invalid expression in precheck".into()));
        }
        let mut pairs = Vec::new();
        for (i, (a, _)) in queries.iter().enumerate() {
            let row = if targets.is_empty() {
                &queries[i..]
            } else {
                targets.as_slice()
            };
            for (b, _) in row {
                let (lo, hi) = corr_pair_key(*a, *b);
                let v = if a == b {
                    Some(1.)
                } else {
                    self.comparisons += 1;
                    (self.value)(lo, hi)
                };
                pairs.push(SignedCorrPair {
                    left_id: *a,
                    right_id: *b,
                    mean_rank_corr: v,
                    overlap_days: usize::from(v.is_some()),
                });
            }
        }
        Ok(ComputeResponse::EvalGru(Box::new(
            EvalGruResponse::CorrPairs(pairs),
        )))
    }
}

impl Pairs {
    fn new(value: Correlation) -> Self {
        Self {
            value,
            invalid_expr: None,
            comparisons: 0,
            requests: 0,
            largest: 0,
        }
    }

    fn select(
        &mut self,
        selection: &Selection<'_>,
        resume: Option<(&RollingPosition, &[i64])>,
        checkpoint: impl FnMut(&RollingPosition, &[i64]) -> Result<()>,
    ) -> Result<Vec<i64>> {
        let end = TradeDate::from_ymd(2024, 1, 2).unwrap();
        let prep = PrepareSeedEvalOutput {
            eval: EvalConfig::new(end),
            resolved_end: end,
            eval_config_hash: String::new(),
            fp_config_hash: String::new(),
            panel_scope: String::new(),
            calendar_dates: vec![],
        };
        let exprs = selection
            .ranked
            .iter()
            .map(|r| (r.factor_id, "close"))
            .collect();
        selection
            .select(
                resume,
                |wave, kept, limit| {
                    rolling_corr::compare_wave(self, &prep, &exprs, wave, kept, limit, None)
                },
                checkpoint,
            )
            .map(|(selected, _)| selected)
    }
}

fn compare_to_reference(
    spec: &FactorSetFilterSpec,
    ranked: &[FactorSetItemSummary],
    previous: &[i64],
    correlation: Correlation,
) -> (Vec<i64>, Pairs) {
    let rolling = spec.rolling.as_ref().unwrap();
    let expected = select_slice_with_hysteresis(ranked, previous, spec, rolling, 242., |a, b| {
        let (lo, hi) = corr_pair_key(a, b);
        correlation(lo, hi).unwrap_or_default()
    });
    let selection = Selection {
        spec,
        rolling,
        ann: 242.,
        study_fee_bps: 0.0,
        previous,
        ranked,
    };
    let mut backend = Pairs::new(correlation);
    let mut saves = vec![];
    let actual = backend
        .select(&selection, None, |p, ids| {
            saves.push((p.clone(), ids.to_vec()));
            Ok(())
        })
        .unwrap();
    let (n, j) = changes(previous, &actual);
    assert_eq!((&actual, n, j), (&expected.0, expected.1, expected.2));
    let stats = backend.clone();
    for (p, ids) in &saves {
        let restarted = backend
            .select(&selection, Some((p, ids)), |_, _| Ok(()))
            .unwrap();
        assert_eq!(restarted, actual);
    }
    if let Some((p, ids)) = saves.first_mut() {
        p.next = ranked.len() + 1;
        assert!(
            selection
                .select(Some((p, ids)), |_, _, _| panic!(), |_, _| panic!())
                .is_err()
        );
    }
    (actual, stats)
}

fn spec() -> FactorSetFilterSpec {
    FactorSetFilterSpec {
        max_factors: Some(30),
        max_abs_rank_corr: Some(0.55),
        rolling: Some(FactorSetRollingSpec {
            step_bars: 242,
            window_bars: 484,
            eval_horizon: 5,
            head_quantile: 0.05,
            max_replacements: Some(8),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    }
}

fn dual_spec() -> FactorSetFilterSpec {
    FactorSetFilterSpec {
        max_factors: Some(30),
        max_abs_rank_corr: Some(0.55),
        round_trip_cost_bps: Some(35.0),
        min_net_top5_excess_5d: Some(0.10),
        min_two_sided_turnover: Some(0.05),
        max_two_sided_turnover: Some(0.95),
        min_autocorr: Some(0.1),
        max_autocorr: Some(0.99),
        research: ResearchFilter {
            min_top5_ir_5d: Some(2.35),
            min_rank_ic_ir_5d: Some(0.25),
            min_coverage: Some(0.7),
            max_tie_ratio: Some(0.2),
            ..Default::default()
        },
        rolling: Some(FactorSetRollingSpec {
            step_bars: 242,
            window_bars: 484,
            eval_horizon: 5,
            head_quantile: 0.05,
            max_replacements: Some(8),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    }
}

fn fill_hygiene(item: &mut FactorSetItemSummary) {
    item.research.coverage = Some(0.9);
    item.research.tie_ratio = Some(0.05);
    item.two_sided_turnover = Some(0.3);
    item.rank_autocorr_1d = Some(0.6);
}

fn fill_challenger_pass(item: &mut FactorSetItemSummary) {
    fill_hygiene(item);
    item.research.custom_head_ann_excess = Some(0.25);
    item.research.custom_head_one_sided_turnover = Some(0.1);
    item.research.top5_ann_excess_5d = Some(0.25);
    item.research.top5_one_sided_turnover_5d = Some(0.1);
    item.research.top5_ir_5d = Some(3.0);
    item.research.rank_ic_ir_5d = Some(0.5);
    item.ir = Some(2.0);
    item.fitness = Some(2.0);
    item.rank_ic_mean = Some(0.05);
    item.positive_year_ratio = Some(0.8);
}

#[test]
fn ordered_waves_match_full_matrix_and_resume_after_any_batch() {
    let ranked: Vec<_> = (1..=78)
        .map(|id| {
            let mut item = mk_item(id, 0.25);
            fill_challenger_pass(&mut item);
            if id % 5 == 0 {
                item.research.custom_head_ann_excess = Some(-1.0);
            } else if id % 7 == 0 {
                item.research.custom_head_ann_excess = None;
            }
            if id % 3 == 0 && id % 4 == 0 {
                // Soft-retain-only incumbent (fails challenger gates, passes hygiene + net > 0).
                item.research.top5_ir_5d = Some(1.5);
                item.research.rank_ic_ir_5d = Some(0.1);
            }
            if id % 11 == 0 {
                item.research.coverage = Some(0.5);
            }
            if id % 13 == 0 {
                item.research.tie_ratio = Some(0.3);
            }
            item
        })
        .collect();
    let old: Vec<_> = (3..=105).step_by(3).collect();
    fn signed(a: i64, b: i64) -> Option<f64> {
        match (a * 13 + b * 31) % 23 {
            1 => Some(-0.8),
            2 => Some(0.55),
            3 => Some(-0.55),
            4 => None,
            _ => Some(0.1),
        }
    }
    for base in [spec(), dual_spec()] {
        for max in [Some(1), Some(27), None] {
            for rep in [None, Some(0), Some(8), Some(45)] {
                let mut s = base.clone();
                s.max_factors = max;
                s.rolling.as_mut().unwrap().max_replacements = rep;
                if max != Some(1) {
                    s.include_ids = vec![6, 7, 301, 6];
                }
                compare_to_reference(&s, &ranked, &old, signed);
                compare_to_reference(&s, &ranked, &[], signed);
                s.max_abs_rank_corr = None;
                let (_, counts) = compare_to_reference(&s, &ranked, &old, signed);
                assert_eq!(counts.requests, 0);
            }
        }
    }
}

#[test]
fn prevents_seat_collapse_with_dual_layer_gate_and_vacancy_refill() {
    // Exact Scenario 1:
    // max_factors = 30, max_replacements = 8, Slice 0 had 30 incumbents (1..=30).
    // Slice 1:
    // - 3 incumbents pass full challenger gate (1..=3)
    // - 18 incumbents fail challenger gate but satisfy hygiene + net_head_excess > 0 (4..=21)
    // - 9 incumbents fail net_head_excess <= 0 (22..=30)
    // - 15 strong challengers pass full challenger gate (31..=45)
    // - 5 weak challengers fail challenger gate (46..=50)
    let mut ranked = Vec::new();
    for id in 31..=45 {
        let mut item = mk_item(id, 0.25);
        fill_challenger_pass(&mut item);
        ranked.push(item);
    }
    for id in 46..=50 {
        let mut item = mk_item(id, 0.20);
        fill_hygiene(&mut item);
        item.research.top5_ir_5d = Some(1.5);
        item.research.top5_ann_excess_5d = Some(0.05);
        item.research.top5_one_sided_turnover_5d = Some(0.1);
        item.research.rank_ic_ir_5d = Some(0.1);
        ranked.push(item);
    }
    for id in 1..=3 {
        let mut item = mk_item(id, 0.22);
        fill_challenger_pass(&mut item);
        ranked.push(item);
    }
    for id in 4..=21 {
        let mut item = mk_item(id, 0.05);
        fill_hygiene(&mut item);
        item.research.top5_ir_5d = Some(1.5);
        item.research.top5_ann_excess_5d = Some(0.05);
        item.research.top5_one_sided_turnover_5d = Some(0.1);
        item.research.rank_ic_ir_5d = Some(0.1);
        ranked.push(item);
    }
    for id in 22..=30 {
        let mut item = mk_item(id, 0.001); // net excess <= 0 after 35 bps / 5d cost drag
        fill_hygiene(&mut item);
        item.research.top5_ir_5d = Some(1.0);
        item.research.top5_ann_excess_5d = Some(0.001);
        item.research.top5_one_sided_turnover_5d = Some(0.1);
        item.research.rank_ic_ir_5d = Some(0.05);
        ranked.push(item);
    }
    let previous: Vec<i64> = (1..=30).collect();
    let s = dual_spec();
    let (ids, _) = compare_to_reference(&s, &ranked, &previous, |_, _| Some(0.1));
    let mut expected: Vec<i64> = (1..=21).collect();
    expected.extend(31..=39);
    assert_eq!(ids, expected);
    assert_eq!(ids.len(), 30);
    assert_eq!(changes(&previous, &ids).0, 9);
}

#[test]
fn stage_b_rejects_weak_incumbents_beyond_retention_goal() {
    let s = dual_spec(); // cap = 30, max_rep = 8 -> goal = 22
    let previous: Vec<i64> = (1..=26).collect();
    let make_ranked = |incumbent_23_strong: bool| {
        let mut ranked = Vec::new();
        for id in 1..=25 {
            let mut item = mk_item(id, 0.05);
            if id == 23 && incumbent_23_strong {
                fill_challenger_pass(&mut item);
            } else {
                fill_hygiene(&mut item);
                item.research.top5_ir_5d = Some(1.5);
                item.research.top5_ann_excess_5d = Some(0.05);
                item.research.top5_one_sided_turnover_5d = Some(0.1);
                item.research.rank_ic_ir_5d = Some(0.1);
            }
            ranked.push(item);
        }
        // Only 3 strong challengers available.
        for id in 101..=103 {
            let mut item = mk_item(id, 0.25);
            fill_challenger_pass(&mut item);
            ranked.push(item);
        }
        ranked
    };
    // Weak incumbents 23..=25 must not sneak in during Stage B -> 22 + 3 = 25.
    let (weak_ids, _) = compare_to_reference(&s, &make_ranked(false), &previous, |_, _| Some(0.1));
    assert_eq!(weak_ids.len(), 25);
    assert!((23..=25).all(|id| !weak_ids.contains(&id)));

    // Incumbent 23 passing the full challenger gate legitimately enters during Stage B -> 22 + 4 = 26.
    let (strong_ids, _) = compare_to_reference(&s, &make_ranked(true), &previous, |_, _| Some(0.1));
    assert_eq!(strong_ids.len(), 26);
    assert!(strong_ids.contains(&23));
    assert!(!strong_ids.contains(&24) && !strong_ids.contains(&25));
}

#[test]
fn retention_enforces_hygiene_excludes_recovery_and_fill_digest() {
    // 1. All 6 hygiene bounds + exclude_ids + net_head_excess (<= 0 and None) fail Stage A,
    //    while all challenger-only return/IR gates are ignored by Stage A.
    let mut s = dual_spec();
    s.exclude_ids = vec![9];
    s.min_ir = Some(2.0);
    s.min_fitness = Some(2.0);
    s.min_abs_rank_ic = Some(0.05);
    s.min_net_top5_excess_10d = Some(0.10);
    s.min_positive_year_ratio = Some(0.8);
    s.research.min_top5_ir = Some(2.0);
    s.research.min_top5_ir_10d = Some(2.0);
    s.research.min_top5_ir_20d = Some(2.0);

    let mut ranked = Vec::new();
    // 1: soft-retain incumbent failing every challenger-only threshold.
    let mut keeper = mk_item(1, 0.05);
    fill_hygiene(&mut keeper);
    keeper.research.top5_ir_5d = Some(1.0);
    keeper.research.top5_ir_10d = Some(1.0);
    keeper.research.top5_ir_20d = Some(1.0);
    keeper.research.top5_ir = Some(1.0);
    keeper.research.rank_ic_ir_5d = Some(0.05);
    keeper.ir = Some(0.1);
    keeper.fitness = Some(0.1);
    keeper.rank_ic_mean = Some(0.001);
    keeper.positive_year_ratio = Some(0.1);
    ranked.push(keeper);

    // 2..=7: fail each of the 6 hygiene bounds; 8: net<=0; 9: excluded; 10: net==None.
    for id in 2..=10 {
        let mut item = mk_item(id, 0.05);
        fill_hygiene(&mut item);
        item.research.top5_ir_5d = Some(1.0);
        match id {
            2 => item.research.coverage = Some(0.5),
            3 => item.research.tie_ratio = Some(0.3),
            4 => item.two_sided_turnover = Some(0.01),
            5 => item.two_sided_turnover = Some(0.99),
            6 => item.rank_autocorr_1d = Some(0.05),
            7 => item.rank_autocorr_1d = Some(0.995),
            8 => item.research.custom_head_ann_excess = Some(0.0),
            10 => item.research.custom_head_ann_excess = None,
            _ => {}
        }
        ranked.push(item);
    }
    let previous: Vec<i64> = (1..=10).collect();
    let (kept, _) = compare_to_reference(&s, &ranked, &previous, |_, _| Some(0.1));
    assert_eq!(kept, [1]);

    // 2. Underfilled previous slice (len 12, cap 30, R 8 -> goal 22) retains all surviving and refills to 30.
    let mut underfilled_ranked = Vec::new();
    for id in 1..=12 {
        let mut item = mk_item(id, 0.05);
        fill_hygiene(&mut item);
        item.research.top5_ir_5d = Some(1.5);
        underfilled_ranked.push(item);
    }
    for id in 101..=120 {
        let mut item = mk_item(id, 0.25);
        fill_challenger_pass(&mut item);
        underfilled_ranked.push(item);
    }
    let (refilled, _) = compare_to_reference(
        &dual_spec(),
        &underfilled_ranked,
        &(1..=12).collect::<Vec<_>>(),
        |_, _| Some(0.1),
    );
    assert_eq!(refilled.len(), 30);
    assert_eq!(&refilled[..12], &(1..=12).collect::<Vec<_>>()[..]);

    // 3. max_factors = None falls back to goal = prev.len().saturating_sub(max_rep).
    let mut uncapped = dual_spec();
    uncapped.max_factors = None;
    uncapped.rolling.as_mut().unwrap().max_replacements = Some(2);
    let (uncapped_ids, _) = compare_to_reference(
        &uncapped,
        &underfilled_ranked,
        &(1..=12).collect::<Vec<_>>(),
        |_, _| Some(0.1),
    );
    // goal = 12 - 2 = 10 weak incumbents retained; 20 strong challengers fill the rest (no cap).
    assert_eq!(uncapped_ids.len(), 30);
    assert_eq!(&uncapped_ids[..10], &(1..=10).collect::<Vec<_>>()[..]);

    // 4. Flipping `fill` eligibility changes ranking_digest even with identical ranking & retain flags.
    let fill_spec = dual_spec();
    let rolling = fill_spec.rolling.as_ref().unwrap();
    let mut r1 = vec![mk_item(100, 0.25)];
    fill_challenger_pass(&mut r1[0]);
    let mut r2 = r1.clone();
    r2[0].research.top5_ir_5d = Some(1.0);
    let capture = |items: &[FactorSetItemSummary]| {
        let sel = Selection {
            spec: &fill_spec,
            rolling,
            ann: 242.,
            study_fee_bps: 0.0,
            previous: &[],
            ranked: items,
        };
        let mut digest = None;
        sel.select(
            None,
            |_, _, _| Ok(Default::default()),
            |pos, _| {
                digest = Some(pos.ranking_digest.clone());
                Ok(())
            },
        )
        .unwrap();
        digest
    };
    assert!(capture(&r1).is_some());
    assert!(capture(&r2).is_none());
    // Also verify digest difference when another item keeps a checkpoint emitted.
    let mut strong = mk_item(101, 0.25);
    fill_challenger_pass(&mut strong);
    r1.push(strong.clone());
    r2.push(strong);
    assert_ne!(capture(&r1), capture(&r2));
}

#[test]
fn incident_792_bounds_work_and_restarts_from_one_checkpoint() {
    let cfg = spec();
    let ranked: Vec<_> = (1..=10_916).map(|id| mk_item(id, 0.25)).collect();
    let selection = Selection {
        spec: &cfg,
        rolling: cfg.rolling.as_ref().unwrap(),
        ann: 242.,
        study_fee_bps: 0.0,
        previous: &[],
        ranked: &ranked,
    };
    // Non-diagonal comparisons include speculative checks against kept members.
    let cases: [(Correlation, i64, usize, usize, usize); 3] = [
        (|_, _| Some(0.), 30, 435, 8, 2),
        (|_, _| Some(1.), 1, 11_168, 1_367, 455),
        (
            |a, b| Some(f64::from(a == 1 && b >= 30)),
            29,
            316_124,
            2_730,
            456,
        ),
    ];
    for (value, count, comparisons, requests, checkpoints) in cases {
        let mut backend = Pairs::new(value);
        let mut saved = None;
        let mut saves = 0;
        let ids = backend
            .select(&selection, None, |cursor, ids| {
                saves += 1;
                if saves == checkpoints / 2 {
                    saved = Some((cursor.clone(), ids.to_vec()));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(ids, (1..=count).collect::<Vec<_>>());
        assert_eq!(
            (backend.comparisons, backend.requests, saves),
            (comparisons, requests, checkpoints)
        );
        assert!(backend.largest <= 24);
        let (position, prefix) = saved.unwrap();
        let replay = backend
            .select(&selection, Some((&position, &prefix)), |_, _| Ok(()))
            .unwrap();
        assert_eq!(ids, replay);
    }
}

#[test]
fn shuffled_small_pools_match_greedy_reference_with_missing_and_boundary_signals() {
    let ranked: Vec<_> = [9, 4, 7, 3, 1, 5, 8, 2, 6]
        .into_iter()
        .map(|id| mk_item(id, if id == 4 { -1. } else { 0.25 }))
        .collect();
    let signals: [Correlation; 3] = [
        |_, _| None,
        |a, b| Some(if (a + b) % 2 == 0 { 0.55 } else { -0.55 }),
        |a, b| match (a + b) % 4 {
            0 => None,
            1 => Some(-0.55),
            2 => Some(0.55),
            _ => Some(-0.550_001),
        },
    ];
    let old = [4, 6, 3, 7];
    for cap in [1, 2, 3, 5] {
        for replacements in [None, Some(0), Some(1), Some(2), Some(5)] {
            for include_ids in [vec![], vec![6], vec![8, 4, 8, 99]] {
                let mut cfg = spec();
                cfg.max_factors = Some(cap);
                cfg.rolling.as_mut().unwrap().max_replacements = replacements;
                cfg.include_ids = include_ids;
                for value in signals {
                    let (ids, _) = compare_to_reference(&cfg, &ranked, &old, value);
                    assert_eq!(
                        ids.iter()
                            .copied()
                            .collect::<std::collections::HashSet<_>>()
                            .len(),
                        ids.len()
                    );
                    assert!(
                        ids.iter()
                            .all(|id| ranked.iter().any(|item| item.factor_id == *id))
                    );
                }
            }
        }
    }
}

#[test]
fn expanded_wave_stops_at_the_exact_rank_in_both_passes() {
    let ranked: Vec<_> = [7, 8, 3, 1, 4, 2, 6, 5]
        .into_iter()
        .map(|id| mk_item(id, 0.25))
        .collect();
    let mut cfg = spec();
    cfg.include_ids = vec![1];
    cfg.max_factors = Some(3);
    cfg.rolling.as_mut().unwrap().max_replacements = Some(1);
    let selection = Selection {
        spec: &cfg,
        rolling: cfg.rolling.as_ref().unwrap(),
        ann: 242.,
        study_fee_bps: 0.0,
        previous: &[1, 7, 4, 6, 5],
        ranked: &ranked,
    };
    // Retain rejects 7 then takes 4, skipping new IDs. Fill rejects 7
    // again, then takes 8. Both have more candidates in the precheck.
    let value: Correlation = |a, b| Some(if (a, b) == (1, 7) { -0.6 } else { 0.55 });
    let mut backend = Pairs::new(value);
    let mut saves = Vec::new();
    let actual = backend
        .select(&selection, None, |p, ids| {
            saves.push((p.phase, p.next, ids.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        saves,
        [
            (RollingPhase::Retain, 1, vec![1]),
            (RollingPhase::Retain, 5, vec![1, 4]),
            (RollingPhase::Fill, 1, vec![1, 4]),
            (RollingPhase::Fill, 2, vec![1, 4, 8]),
        ]
    );
    assert_eq!(actual, [1, 4, 8]);
    assert_eq!((backend.requests, backend.comparisons), (4, 16));
    compare_to_reference(&cfg, &ranked, selection.previous, value);
}

#[test]
fn precheck_failure_never_commits_a_partial_wave() {
    let ranked: Vec<_> = (1..=5).map(|id| mk_item(id, 0.25)).collect();
    let mut cfg = spec();
    cfg.max_factors = Some(2);
    cfg.include_ids = vec![1];
    let selection = Selection {
        spec: &cfg,
        rolling: cfg.rolling.as_ref().unwrap(),
        ann: 242.,
        study_fee_bps: 0.0,
        previous: &[],
        ranked: &ranked,
    };
    let mut backend = Pairs::new(|a, b| Some(f64::from((a, b) == (1, 2))));
    // 3 would fill the last slot, but the same precheck fails on 5.
    backend.invalid_expr = Some(5);
    let mut saved = None;
    let error = backend
        .select(&selection, None, |p, ids| {
            saved = Some((p.clone(), ids.to_vec()));
            Ok(())
        })
        .unwrap_err();
    backend.invalid_expr = None;
    assert_eq!(error, invalid("invalid expression in precheck"));
    let (cursor, prefix) = saved.unwrap();
    assert_eq!((cursor.next, prefix.as_slice()), (2, &[1][..]));
    let ids = backend
        .select(&selection, Some((&cursor, &prefix)), |_, _| Ok(()))
        .unwrap();
    assert_eq!(ids, [1, 3]);
}

#[test]
fn one_vacancy_needs_no_challenger_pairs() {
    let ranked: Vec<_> = (1..=9).map(|id| mk_item(id, 0.25)).collect();
    let mut cfg = spec();
    cfg.max_factors = Some(2);
    cfg.rolling.as_mut().unwrap().max_replacements = Some(1);
    let (ids, backend) = compare_to_reference(&cfg, &ranked, &[1, 10], |a, b| {
        assert_eq!(a, 1);
        Some(f64::from(b < 5))
    });
    assert_eq!(ids, [1, 5]);
    assert_eq!((backend.requests, backend.comparisons), (2, 8));
}

#[test]
fn peer_conflict_in_expanded_wave_keeps_the_unconsumed_suffix() {
    let ranked: Vec<_> = (1..=12).map(|id| mk_item(id, 0.25)).collect();
    let mut cfg = spec();
    cfg.include_ids = vec![1];
    cfg.max_factors = Some(3);
    // First wave rejects both. The precheck then passes 4 and 5 against 1,
    // but 5 conflicts with the newly selected 4, so 6 must still be visited.
    let (ids, _) = compare_to_reference(&cfg, &ranked, &[], |a, b| {
        Some(f64::from(matches!((a, b), (1, 2 | 3) | (4, 5))))
    });
    assert_eq!(ids, [1, 4, 6]);
}

#[test]
fn field_group_quotas_multilabel_min_reserve_backfill_and_resume_bit_exact() {
    use qsuite_factor::FieldGroup;
    let make = |id: i64, groups: Vec<FieldGroup>| {
        let mut item = mk_item(id, 0.25);
        fill_challenger_pass(&mut item);
        item.field_groups = groups;
        item
    };
    // Ranked pool:
    // 1, 2, 3, 4: pure ohlcv (1, 2, 3 are previous incumbents)
    // 5: ohlcv + intraday (multi-label, conflicts with 2)
    // 6: pure intraday
    // 7: pure fundamental (only 1 fundamental in pool, so fundamental.min=2 triggers Backfill!)
    // 8: pure flow_margin
    // 9: pure ohlcv (blocked by ohlcv.max=3 once 3 ohlcv chosen)
    let ranked = vec![
        make(1, vec![FieldGroup::Ohlcv]),
        make(2, vec![FieldGroup::Ohlcv]),
        make(3, vec![FieldGroup::Ohlcv]),
        make(4, vec![FieldGroup::Ohlcv]),
        make(5, vec![FieldGroup::Ohlcv, FieldGroup::Intraday]),
        make(6, vec![FieldGroup::Intraday]),
        make(7, vec![FieldGroup::Fundamental]),
        make(8, vec![FieldGroup::FlowMargin]),
        make(9, vec![FieldGroup::Ohlcv]),
    ];
    let mut cfg = dual_spec();
    cfg.max_factors = Some(5);
    cfg.rolling.as_mut().unwrap().max_replacements = Some(2); // goal = 3
    cfg.field_group_quotas.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(2),
            ..Default::default()
        },
    );
    cfg.field_group_quotas.insert(
        FieldGroup::Intraday,
        FieldGroupQuota {
            min: Some(1),
            ..Default::default()
        },
    );
    cfg.field_group_quotas.insert(
        FieldGroup::Fundamental,
        FieldGroupQuota {
            min: Some(2),
            ..Default::default()
        },
    );
    let selection = Selection {
        spec: &cfg,
        rolling: cfg.rolling.as_ref().unwrap(),
        ann: 242.,
        study_fee_bps: 0.0,
        previous: &[1, 2, 3],
        ranked: &ranked,
    };
    let corr_fn: Correlation = |a, b| Some(if (a, b) == (2, 5) { 0.85 } else { 0.1 });
    let mut backend = Pairs::new(corr_fn);
    let end = TradeDate::from_ymd(2024, 1, 2).unwrap();
    let prep = PrepareSeedEvalOutput {
        eval: EvalConfig::new(end),
        resolved_end: end,
        eval_config_hash: String::new(),
        fp_config_hash: String::new(),
        panel_scope: String::new(),
        calendar_dates: vec![],
    };
    let exprs: HashMap<i64, &str> = ranked.iter().map(|r| (r.factor_id, "close")).collect();
    let mut saves = Vec::new();
    let (actual, shortfalls) = selection
        .select(
            None,
            |wave, kept, limit| {
                rolling_corr::compare_wave(&mut backend, &prep, &exprs, wave, kept, limit, None)
            },
            |p, ids| {
                saves.push((p.clone(), ids.to_vec()));
                Ok(())
            },
        )
        .unwrap();

    // Retain admits 1, 2 (hits ohlcv.max=2 so 3 is blocked!).
    // Fill has rem=3, deficit=intraday(1)+fundamental(2)=3 -> min-reserved!
    // 4 (ohlcv) rejected by upper; 5 (ohlcv+intraday) rejected by ohlcv.max=2;
    // 6 (intraday) admitted (rem=2, def=2); 7 (fundamental) admitted (rem=1, def=1);
    // 8 (flow_margin) deferred to Backfill; 9 (ohlcv) rejected by upper.
    // Backfill runs on [8] -> admits 8 (fills cap=5!).
    assert_eq!(actual, vec![1, 2, 6, 7, 8]);
    assert_eq!(
        shortfalls,
        vec![FieldGroupQuotaShortfall {
            field_group: FieldGroup::Fundamental,
            required_min: 2,
            actual_count: 1,
        }]
    );
    assert!(saves.iter().any(|(p, _)| p.phase == RollingPhase::Backfill));

    // Resuming from EVERY saved checkpoint (Retain, Fill, and Backfill) yields bit-exact result.
    for (p, ids) in &saves {
        let mut replay_backend = Pairs::new(corr_fn);
        let (restarted, restarted_sf) = selection
            .select(
                Some((p, ids)),
                |wave, kept, limit| {
                    rolling_corr::compare_wave(
                        &mut replay_backend,
                        &prep,
                        &exprs,
                        wave,
                        kept,
                        limit,
                        None,
                    )
                },
                |_, _| Ok(()),
            )
            .unwrap();
        assert_eq!(restarted, actual, "mismatch resuming from {p:?}");
        assert_eq!(restarted_sf, shortfalls, "shortfall mismatch from {p:?}");
    }
}
