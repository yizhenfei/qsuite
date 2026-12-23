use super::*;
use rolling_select::{Selection, changes};

#[derive(Clone)]
struct Pairs {
    value: fn(i64, i64) -> Option<f64>,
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
        self.requests += 1;
        self.largest = self.largest.max(queries.len() + targets.len());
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

fn compare_to_reference(
    spec: &FactorSetFilterSpec,
    ranked: &[FactorSetItemSummary],
    previous: &[i64],
    correlation: fn(i64, i64) -> Option<f64>,
) -> (Vec<i64>, Pairs) {
    let rolling = spec.rolling.as_ref().unwrap();
    let expected = select_slice_with_hysteresis(
        ranked,
        previous,
        &spec.include_ids,
        rolling,
        spec.max_factors,
        spec.max_abs_rank_corr,
        |a, b| {
            let (lo, hi) = corr_pair_key(a, b);
            correlation(lo, hi).unwrap_or_default()
        },
        |i| {
            net_head_excess(
                i.research.custom_head_ann_excess,
                i.research.custom_head_one_sided_turnover,
                rolling.eval_horizon,
                spec.resolved_round_trip_cost_bps(),
                242.,
            )
        },
    );
    let selection = Selection {
        spec,
        rolling,
        ann: 242.,
        previous,
        ranked,
    };
    let end = TradeDate::from_ymd(2024, 1, 2).unwrap();
    let prep = PrepareSeedEvalOutput {
        eval: EvalConfig::new(end),
        resolved_end: end,
        eval_config_hash: String::new(),
        fp_config_hash: String::new(),
        panel_scope: String::new(),
        calendar_dates: vec![],
    };
    let exprs = ranked.iter().map(|r| (r.factor_id, "close")).collect();
    let mut backend = Pairs {
        value: correlation,
        comparisons: 0,
        requests: 0,
        largest: 0,
    };
    let mut compare = |wave: &[i64], kept: &[i64], limit| {
        rolling_corr::compare_wave(&mut backend, &prep, &exprs, wave, kept, limit, None)
    };
    let mut saves = vec![];
    let actual = selection
        .select(None, &mut compare, |p, ids| {
            saves.push((p.clone(), ids.to_vec()));
            Ok(())
        })
        .unwrap();
    let (n, j) = changes(previous, &actual);
    assert_eq!((&actual, n, j), (&expected.0, expected.1, expected.2));
    let stats = backend.clone();
    for (p, ids) in &saves {
        let restarted = selection
            .select(
                Some((p, ids)),
                |wave, kept, limit| {
                    rolling_corr::compare_wave(&mut backend, &prep, &exprs, wave, kept, limit, None)
                },
                |_, _| Ok(()),
            )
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
        }),
        ..Default::default()
    }
}

#[test]
fn ordered_waves_match_full_matrix_and_resume_after_any_batch() {
    let ranked: Vec<_> = (1..=78)
        .map(|id| {
            let mut item = mk_item(id, if id % 5 == 0 { -1. } else { 0.25 });
            if id % 7 == 0 {
                item.research.custom_head_ann_excess = None;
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
    for max in [Some(1), Some(27), None] {
        for rep in [None, Some(0), Some(8), Some(45)] {
            let mut s = spec();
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

#[test]
fn quota_skips_the_long_tail_of_new_candidates_but_not_incumbents() {
    // Reproduce the seventh window's rank positions, not its market data.
    let ranked: Vec<_> = (1..=404).map(|id| mk_item(id, 0.25)).collect();
    let previous = [30, 58, 118, 133, 311, 317, 353, 501, 502, 503];
    let (ids, stats) = compare_to_reference(&spec(), &ranked, &previous, |a, b| {
        let other = if a == 30 { b } else { a };
        let reject = (a == 30 || b == 30)
            && !matches!(
                other,
                1 | 11 | 13 | 21 | 31 | 40 | 47 | 53 | 58 | 118 | 133 | 311 | 317 | 353
            );
        Some(if reject { -0.6 } else { 0.55 })
    });
    assert_eq!(
        ids,
        [
            30, 58, 1, 11, 13, 21, 31, 40, 47, 53, 118, 133, 311, 317, 353
        ]
    );
    assert_eq!(
        (stats.comparisons, stats.requests, stats.largest),
        (1_204, 27, 24)
    );
}
