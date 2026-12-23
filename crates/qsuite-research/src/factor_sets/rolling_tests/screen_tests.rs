use super::*;
use qsuite_factor_types::eval::Top5Screen;
use rolling_eval::WindowEvaluation;

struct Worker {
    full: RollingMockBackend,
    screened: Vec<i64>,
    corrupt: Option<fn(&mut ComputeResponse)>,
}

fn metrics(factor_id: i64, expr_hash: String) -> Top5Screen {
    Top5Screen {
        factor_id,
        expr_hash,
        ir: match factor_id {
            1 | 4 => Some(3.),
            2 => Some(2.8),
            3 => Some(2.8f64.next_down()),
            5 => None,
            _ => Some(2.),
        },
        ann_excess: Some(if factor_id == 4 { 0.1 } else { 0.25 }),
        one_sided_turnover: Some(0.2),
    }
}

impl KernelBackend for Worker {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let mut out = if let ComputeRequest::ScreenTop5(batch) = req {
            let items = batch
                .items
                .into_iter()
                .map(|(id, expr)| {
                    self.screened.push(id);
                    metrics(id, compile(&expr).unwrap().expr_hash)
                })
                .collect();
            ComputeResponse::Top5Screened(ScreenTop5Output {
                eval_config_hash: self.full.eval_config_hash.clone(),
                horizon: batch.horizon,
                items,
            })
        } else {
            assert!(matches!(&req,ComputeRequest::EvalSeeds(batch) if batch.omit_series));
            let mut response = self.full.execute_request(req, stop)?;
            let ComputeResponse::SeedsEvaluated(out) = &mut response else {
                panic!()
            };
            for row in &mut out.items {
                let m = metrics(row.factor_id, String::new());
                let r = row.report.as_mut().unwrap().research.as_mut().unwrap();
                r.top5_ir_5d = m.ir;
                r.top5_ann_excess_5d = m.ann_excess;
                r.top5_one_sided_turnover_5d = m.one_sided_turnover;
            }
            response
        };
        if let Some(corrupt) = self.corrupt {
            corrupt(&mut out);
        }
        Ok(out)
    }
}

fn fixture(store: &FactorService, n: usize) -> (Vec<Candidate>, PrepareSeedEvalOutput, Worker) {
    let compiled = (1..=n)
        .map(|i| {
            let raw = format!("close + open * {i}");
            let id = add_factor(store, &raw, "2024-01-01");
            let expr = format!("[steps]\noutput = '{raw}'");
            let c = compile(&expr).unwrap();
            Candidate {
                id,
                expr,
                hash: c.expr_hash,
                warmup: c.warmup_days,
            }
        })
        .collect();
    let end = TradeDate::from_ymd(2024, 1, 1).unwrap();
    let prep = PrepareSeedEvalOutput {
        eval: EvalConfig::new(end),
        resolved_end: end,
        eval_config_hash: "window".into(),
        fp_config_hash: "fp-mock".into(),
        panel_scope: "scope-mock".into(),
        calendar_dates: vec![],
    };
    let full = RollingMockBackend {
        calendar: vec![end],
        eval_config_hash: prep.eval_config_hash.clone(),
        supply_calls: vec![],
        evaluated_ids: vec![],
    };
    (
        compiled,
        prep,
        Worker {
            full,
            screened: vec![],
            corrupt: None,
        },
    )
}

fn spec() -> FactorSetFilterSpec {
    serde_json::from_value(serde_json::json!({
        "min_top5_ir_5d":2.8,"min_net_top5_excess_5d":0.1,"round_trip_cost_bps":30,
        "rolling":{"window_bars":484,"step_bars":242,"eval_horizon":5}
    }))
    .unwrap()
}

#[test]
fn interrupted_screen_reuses_completed_rows_and_preserves_mandatory_full_reports() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
    let (compiled, prepared, mut worker) = fixture(&store, 520);
    let mut spec = spec();
    spec.include_ids = vec![519];
    let window = WindowEvaluation {
        store: &store,
        prepared: &prepared,
        spec: &spec,
        compiled: &compiled,
        ann: 242.,
        stop: None,
    };
    // 519 is explicitly included, 520 needs a report for the final detail view.
    let required = HashSet::from([519, 520]);
    let first = window.ranked(&mut worker, &required, &[], |_, done, total| {
        if done == 512 && total == 518 {
            return Err(FactorServiceError::Interrupted("pause".into()));
        }
        Ok(())
    });
    assert!(matches!(first, Err(FactorServiceError::Interrupted(_))));
    assert_eq!(worker.screened.len(), 512);
    assert!(worker.full.evaluated_ids.is_empty());
    let mut counts = Vec::new();
    let (resumed, resumed_stats) = window
        .ranked(&mut worker, &required, &[], |_, n, total| {
            counts.push((n, total));
            Ok(())
        })
        .unwrap();
    assert_eq!(counts, [(512, 518), (518, 518), (0, 5), (5, 5)]);
    assert_eq!((resumed_stats.screened, resumed_stats.evaluated), (6, 5));
    assert_eq!(worker.screened, (1..=518).collect::<Vec<_>>());
    assert_eq!(worker.full.evaluated_ids, [1, 2, 3, 519, 520]);
    assert_eq!(
        resumed.iter().map(|v| v.factor_id).collect::<Vec<_>>(),
        [1, 2, 519]
    );
    let (warm, warm_stats) = window
        .ranked(&mut worker, &required, &[], |_, _, _| panic!("warm hit"))
        .unwrap();
    assert_eq!(resumed, warm);
    assert_eq!((warm_stats.screened, warm_stats.evaluated), (0, 0));
    assert_eq!(worker.screened.len(), 518);
    assert_eq!(worker.full.evaluated_ids.len(), 5);
    let mut relaxed = spec.clone();
    relaxed.research.min_top5_ir_5d = Some(2.);
    let changed = WindowEvaluation {
        spec: &relaxed,
        ..window
    };
    let (more, changed_stats) = changed
        .ranked(&mut worker, &required, &[], |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(more.len(), 518); // reject 4 on net and 5 on missing IR
    assert_eq!((changed_stats.screened, changed_stats.evaluated), (0, 513));
    assert_eq!(worker.screened.len(), 518);
    assert_eq!(worker.full.evaluated_ids.len(), 518);
    let mut all = spec.clone();
    all.min_net_top5_excess_5d = None;
    all.research.min_top5_ir_5d = None;
    let ungated = WindowEvaluation {
        spec: &all,
        ..changed
    };
    assert_eq!(
        ungated
            .ranked(&mut worker, &required, &[], |_, _, _| Ok(()))
            .unwrap()
            .0
            .len(),
        520
    );
    assert_eq!(worker.full.evaluated_ids.len(), 520);
    assert_eq!(
        window
            .ranked(&mut worker, &required, &[], |_, _, _| panic!())
            .unwrap()
            .0,
        resumed
    );
}

#[test]
fn malformed_worker_results_cannot_pollute_either_cache() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
    let (compiled, prepared, mut worker) = fixture(&store, 2);
    let filter = spec();
    let window = WindowEvaluation {
        store: &store,
        prepared: &prepared,
        spec: &filter,
        compiled: &compiled,
        ann: 242.,
        stop: None,
    };
    type Corrupt = fn(&mut ComputeResponse);
    let faults: [Corrupt; 4] = [
        |r| {
            if let ComputeResponse::Top5Screened(b) = r {
                b.items.swap(0, 1);
            }
        },
        |r| {
            if let ComputeResponse::Top5Screened(b) = r {
                b.horizon = 1;
            }
        },
        |r| {
            if let ComputeResponse::Top5Screened(b) = r {
                b.eval_config_hash.clear();
            }
        },
        |r| {
            if let ComputeResponse::Top5Screened(b) = r {
                b.items[1].expr_hash.clear();
            }
        },
    ];
    for f in faults {
        worker.corrupt = Some(f);
        assert!(
            window
                .ranked(&mut worker, &HashSet::new(), &[], |_, _, _| Ok(()))
                .is_err()
        );
        assert!(
            store
                .load_top5_screens("window", 5, &[1, 2])
                .unwrap()
                .is_empty()
        );
    }
    let faults: [Corrupt; 3] = [
        |r| {
            if let ComputeResponse::SeedsEvaluated(b) = r {
                b.panel_scope.clear();
            }
        },
        |r| {
            if let ComputeResponse::SeedsEvaluated(b) = r {
                b.items[1].report = None;
            }
        },
        |r| {
            if let ComputeResponse::SeedsEvaluated(b) = r {
                b.items[1].report.as_mut().unwrap().eval_config_hash.clear();
            }
        },
    ];
    for f in faults {
        worker.corrupt = Some(f);
        assert!(
            window
                .ranked(&mut worker, &HashSet::new(), &[], |_, _, _| Ok(()))
                .is_err()
        );
        assert!(
            store
                .load_window_evals_by_hash("window", &[1, 2])
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        store.load_top5_screens("window", 5, &[1, 2]).unwrap().len(),
        2
    );
}

struct DualLayerWorker {
    full: RollingMockBackend,
    screened: Vec<i64>,
}

impl KernelBackend for DualLayerWorker {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::ScreenTop5(batch) = req {
            let items = batch
                .items
                .into_iter()
                .map(|(id, expr)| {
                    self.screened.push(id);
                    let pass = id == 7;
                    Top5Screen {
                        factor_id: id,
                        expr_hash: compile(&expr).unwrap().expr_hash,
                        ir: Some(if pass { 3.0 } else { 1.5 }),
                        ann_excess: Some(if pass { 0.25 } else { 0.05 }),
                        one_sided_turnover: Some(0.1),
                    }
                })
                .collect();
            return Ok(ComputeResponse::Top5Screened(ScreenTop5Output {
                eval_config_hash: self.full.eval_config_hash.clone(),
                horizon: batch.horizon,
                items,
            }));
        }
        let mut response = self.full.execute_request(req, stop)?;
        if let ComputeResponse::SeedsEvaluated(out) = &mut response {
            for row in &mut out.items {
                let id = row.factor_id;
                let r = row.report.as_mut().unwrap().research.as_mut().unwrap();
                let strong = id == 7;
                r.top5_ir_5d = Some(if strong { 3.0 } else { 1.5 });
                r.top5_ann_excess_5d = Some(if strong { 0.25 } else { 0.05 });
                r.top5_one_sided_turnover_5d = Some(0.1);
                r.rank_ic_ir_5d = Some(if strong { 0.5 } else { 0.1 });
                r.coverage = Some(if id == 2 { 0.5 } else { 0.9 });
                r.tie_ratio = Some(if id == 3 { 0.3 } else { 0.05 });
                r.custom_head_ann_excess = Some(match id {
                    4 => 0.001, // net excess <= 0 after 35 bps / 5d cost drag (~0.01694)
                    7 => 0.25,
                    _ => 0.05,
                });
                r.custom_head_one_sided_turnover = Some(0.1);
            }
        }
        Ok(response)
    }
}

#[test]
fn soft_retaining_incumbents_bypass_challenger_screen_and_scalar_gate() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
    let (compiled, prepared, base) = fixture(&store, 7);
    let mut worker = DualLayerWorker {
        full: base.full,
        screened: vec![],
    };
    let spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "min_net_top5_excess_5d": 0.10,
        "min_top5_ir_5d": 2.35,
        "min_rank_ic_ir_5d": 0.25,
        "min_coverage": 0.7,
        "max_tie_ratio": 0.2,
        "round_trip_cost_bps": 35.0,
        "max_factors": 30,
        "exclude_ids": [5],
        "rolling": {
            "window_bars": 484,
            "step_bars": 242,
            "eval_horizon": 5,
            "max_replacements": 8
        }
    }))
    .unwrap();
    // 1: soft-retain incumbent (passes hygiene + net>0, fails all 3 challenger gates)
    // 2: incumbent failing min_coverage
    // 3: incumbent failing max_tie_ratio
    // 4: incumbent failing net_head_excess <= 0
    // 5: incumbent in exclude_ids
    // 6: weak challenger (fails ScreenTop5)
    // 7: strong challenger (passes full challenger gate)
    let previous = [1, 2, 3, 4, 5];
    let window = WindowEvaluation {
        store: &store,
        prepared: &prepared,
        spec: &spec,
        compiled: &compiled,
        ann: 242.,
        stop: None,
    };
    // Intentionally pass empty `required` to confirm `previous` itself protects incumbents from ScreenTop5.
    let (ranked, _) = window
        .ranked(&mut worker, &HashSet::new(), &previous, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(worker.screened, [6, 7]);
    assert_eq!(worker.full.evaluated_ids, [1, 2, 3, 4, 5, 7]);
    let mut ids: Vec<_> = ranked.iter().map(|i| i.factor_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [1, 7]);

    // When max_replacements is unset (goal = 0), soft-only incumbents are dropped from ranked.
    let mut no_hysteresis = spec.clone();
    no_hysteresis.rolling.as_mut().unwrap().max_replacements = None;
    let window_no_hyst = WindowEvaluation {
        spec: &no_hysteresis,
        ..window
    };
    let (ranked_no_hyst, _) = window_no_hyst
        .ranked(&mut worker, &HashSet::new(), &previous, |_, _, _| Ok(()))
        .unwrap();
    assert_eq!(
        ranked_no_hyst
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        [7]
    );
}
