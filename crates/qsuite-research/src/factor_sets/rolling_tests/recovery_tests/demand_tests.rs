use super::*;
use qsuite_factor_types::eval::Top5Screen;

const N: i64 = 120;

fn data() -> Build {
    let build = Build::new();
    build
        .store
        .write_tx(|tx| {
            tx.execute("UPDATE factors SET discovery_end_date='2024-01-01'", [])?;
            Ok(())
        })
        .unwrap();
    for i in 6..=N {
        assert_eq!(
            add_factor(&build.store, &format!("close + open * {i}"), "2024-01-01"),
            i
        );
    }
    build
}

fn config(build: &Build) -> FactorSetFilterSpec {
    let mut spec = build.plan().spec;
    spec.max_factors = Some(35);
    spec.max_abs_rank_corr = Some(0.8);
    spec.rolling.as_mut().unwrap().max_replacements = Some(10);
    spec.research.min_top5_ir_5d = Some(0.5);
    spec.min_fitness = Some(1.0);
    spec.sort_by = FactorSetPriority::NetTop5Excess5d;
    spec.round_trip_cost_bps = Some(12.);
    spec.include_ids = vec![110];
    spec
}

#[derive(Default, Debug)]
struct Work {
    screens: usize,
    batches: Vec<usize>,
    pairs: usize,
    requests: usize,
}

struct RankedWorker<'a> {
    inner: &'a mut RollingMockBackend,
    work: Work,
    equal: bool,
}

fn score(id: i64, grid: &str, equal: bool) -> f64 {
    if equal {
        return 0.4;
    }
    if id == N + 4 {
        return 1.0;
    }
    if id > N {
        return 0.01;
    }
    let shift = match grid {
        "2024-01-20" => 0,
        "2024-01-25" => 21,
        "2024-01-30" => 42,
        _ => 63,
    };
    0.9 - ((id - 1 + N - shift) % N) as f64 * 0.005
}

impl KernelBackend for RankedWorker<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        match req {
            ComputeRequest::PrepareSeedEval(ref p) => {
                self.inner.eval_config_hash = p.segment_end.unwrap().to_string();
                self.inner.execute_request(req, stop)
            }
            ComputeRequest::ScreenTop5(batch) => {
                self.work.screens += batch.items.len();
                let grid = &self.inner.eval_config_hash;
                Ok(ComputeResponse::Top5Screened(ScreenTop5Output {
                    eval_config_hash: grid.clone(),
                    horizon: batch.horizon,
                    items: batch
                        .items
                        .into_iter()
                        .map(|(id, expr)| Top5Screen {
                            factor_id: id,
                            expr_hash: compile(&expr).unwrap().expr_hash,
                            ir: Some(2.),
                            ann_excess: Some(score(id, grid, self.equal)),
                            one_sided_turnover: Some(0.1),
                        })
                        .collect(),
                }))
            }
            ComputeRequest::EvalSeeds(ref batch) => {
                self.work.batches.push(batch.items.len());
                let mut response = self.inner.execute_request(req, stop)?;
                let ComputeResponse::SeedsEvaluated(out) = &mut response else {
                    panic!()
                };
                for row in &mut out.items {
                    let report = row.report.as_mut().unwrap();
                    let r = report.research.as_mut().unwrap();
                    r.top5_ir_5d = Some(2.);
                    r.top5_ann_excess_5d =
                        Some(score(row.factor_id, &report.eval_config_hash, self.equal));
                    r.top5_one_sided_turnover_5d = Some(0.1);
                    // Some challengers fail a condition unknown until full evaluation.
                    if row.factor_id % 9 == 0 {
                        report.portfolio.fitness = Some(0.1);
                    }
                }
                Ok(response)
            }
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { queries, targets },
                ..
            }) => {
                self.work.requests += 1;
                let mut pairs = Vec::new();
                for (i, &(left_id, _)) in queries.iter().enumerate() {
                    let targets = if targets.is_empty() {
                        &queries[i..]
                    } else {
                        &targets
                    };
                    for &(right_id, _) in targets {
                        self.work.pairs += usize::from(left_id != right_id);
                        pairs.push(SignedCorrPair {
                            left_id,
                            right_id,
                            overlap_days: 12,
                            mean_rank_corr: Some(if left_id == right_id {
                                1.
                            } else if left_id % 53 == right_id % 53 {
                                -0.91
                            } else {
                                0.1
                            }),
                        });
                    }
                }
                Ok(ComputeResponse::EvalGru(Box::new(
                    EvalGruResponse::CorrPairs(pairs),
                )))
            }
            _ => panic!("unexpected rolling request"),
        }
    }
}

fn run(
    build: &mut Build,
    spec: &FactorSetFilterSpec,
    equal: bool,
) -> (Vec<FactorSetSliceRecord>, Work) {
    let plan = build.plan();
    let mut worker = RankedWorker {
        inner: &mut build.backend.inner,
        work: Work::default(),
        equal,
    };
    let (mut slices, _) = build_rolling_slices_with_backend(
        &build.store,
        &plan.study,
        plan.set_id,
        1,
        spec,
        spec.rolling.as_ref().unwrap(),
        None,
        &[],
        None,
        &mut worker,
        None,
        &mut |_, _, _| Ok(()),
    )
    .unwrap();
    for w in &mut slices {
        w.created_at.clear();
    }
    (slices, worker.work)
}

#[test]
fn cold_warm_and_low_rank_additions_match_independent_full_evaluation() {
    let mut cold = data();
    let mut reference = data();
    let spec = config(&cold);
    let mut all = spec.clone();
    // All synthetic IRs are 2. Removing the necessary gate forces full evaluation
    // on a separate database without changing the scalar eligibility of any ID.
    all.research.min_top5_ir_5d = None;
    let (expected, baseline) = run(&mut reference, &all, false);
    let (actual, first) = run(&mut cold, &spec, false);
    assert_eq!(expected.len(), 4);
    assert_eq!(actual, expected);
    let total = baseline.batches.iter().sum::<usize>();
    assert_eq!(total, 4 * N as usize);
    assert!(
        first.batches.iter().sum::<usize>() < total * 3 / 4,
        "{first:?}"
    );
    assert!(first.pairs > 0 && first.screens > 0);
    assert!(
        actual
            .iter()
            .all(|w| w.factor_ids.len() == 35 && w.factor_ids[0] == 110)
    );
    let ids: HashSet<_> = actual
        .iter()
        .flat_map(|w| w.factor_ids.iter().copied())
        .collect();
    let last = &actual.last().unwrap().eval_config_hash;
    let ids = ids.into_iter().collect::<Vec<_>>();
    assert_eq!(
        cold.store
            .load_window_evals_by_hash(last, &ids)
            .unwrap()
            .len(),
        ids.len()
    );
    for windows in actual.windows(2) {
        let m = cold
            .store
            .load_window_evals_by_hash(&windows[1].eval_config_hash, &windows[0].factor_ids)
            .unwrap();
        assert_eq!(m.len(), 35);
    }
    let (warm, repeat) = run(&mut cold, &spec, false);
    assert_eq!(warm, expected);
    assert_eq!(
        (repeat.screens, repeat.batches.len(), repeat.requests),
        (0, 0, 0),
        "{repeat:?}"
    );
    for i in N + 1..=N + 3 {
        assert_eq!(
            add_factor(&cold.store, &format!("close + open * {i}"), "2024-01-01"),
            i
        );
    }
    let (expanded, extra) = run(&mut cold, &spec, false);
    assert_eq!(expanded, expected);
    assert_eq!(
        (extra.screens, extra.batches.len(), extra.requests),
        (12, 0, 0),
        "{extra:?}"
    );
    eprintln!("full {baseline:?}; cold {first:?}; repeated {repeat:?}; added {extra:?}");

    // A new leader must displace the previous winner even with a fully warm
    // prefix. Its correlation with an old member can change later windows.
    for i in N + 1..=N + 4 {
        let expr = format!("close + open * {i}");
        assert_eq!(add_factor(&reference.store, &expr, "2024-01-01"), i);
        if i == N + 4 {
            assert_eq!(add_factor(&cold.store, &expr, "2024-01-01"), i);
        }
    }
    let (changed, high) = run(&mut cold, &spec, false);
    let (new_expected, _) = run(&mut reference, &all, false);
    assert_eq!(changed, new_expected);
    assert_eq!(changed[0].factor_ids[1], N + 4);
    assert!(high.requests > 0 && high.pairs < first.pairs);
    assert_eq!(high.batches, [1, 1, 1, 1]);
    eprintln!("new leader {high:?}");
}

#[test]
fn restarting_during_a_partial_prefix_reuses_the_wave_and_publishes_the_full_result() {
    let mut build = data();
    let mut reference = data();
    let spec = config(&build);
    let (expected, uninterrupted) = run(&mut reference, &spec, false);
    let store = &build.store;
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "resume partial".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec,
            },
        )
        .unwrap();
    let task = created.task_id.unwrap();
    let mut worker = RankedWorker {
        inner: &mut build.backend.inner,
        work: Work::default(),
        equal: false,
    };
    store
        .write_tx(|tx| {
            let claim = TaskStore::claim_next_task_in(tx, 2, NOW)?.unwrap();
            assert_eq!(claim.task_id, task);
            let cursor = serde_json::json!({
                "set_id": created.set.id, "segment": 1,
                "spec": serde_json::to_string(&created.set.spec).unwrap(),
            });
            TaskStore::bind_task_snapshot_in(
                tx,
                task,
                claim.run_epoch,
                MANIFEST,
                &cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();
    let interrupted = store.execute_study_factor_set_build_with_backend(
        task,
        &mut worker,
        None,
        &mut |_, done, _| {
            let saved = store
                .prepare_factor_set_build(task)?
                .rolling_progress
                .unwrap();
            if done == 0
                && let Some(position) = saved.position
            {
                assert_eq!(position.phase, RollingPhase::Fill);
                let picked = saved.current.unwrap().selected;
                assert!(picked.len() > 1 && picked.len() < 35);
                assert!(expected[0].factor_ids.starts_with(&picked));
                return Err(FactorServiceError::Interrupted("after first wave".into()));
            }
            Ok(())
        },
    );
    assert!(
        matches!(interrupted, Err(FactorServiceError::Interrupted(ref reason)) if reason == "after first wave")
    );
    assert_eq!(worker.work.batches, [33]);
    assert!(worker.work.pairs > 0);
    let old = store.prepare_factor_set_build(task).unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='queued' WHERE task_id=? AND status='running'",
                [task],
            )?;
            let claim = TaskStore::claim_next_task_in(tx, 2, NOW)?.unwrap();
            assert_eq!((claim.task_id, claim.run_epoch), (task, old.run_epoch + 1));
            Ok(())
        })
        .unwrap();
    let mut refill_stages = Vec::new();
    let detail = store
        .execute_study_factor_set_build_with_backend(task, &mut worker, None, &mut |_, done, _| {
            if done == 0 {
                let stage = store
                    .get_study_factor_set(None, created.set.id)?
                    .set
                    .build_stage
                    .unwrap();
                if stage.contains("完整评测") {
                    let current = store.prepare_factor_set_build(task)?;
                    assert_eq!(current.commit_seq, old.commit_seq);
                    assert_eq!(current.rolling_progress, old.rolling_progress);
                    refill_stages.push(stage);
                }
            }
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        refill_stages,
        [
            "第 1/4 片 · 完整评测 33/65 个因子",
            "第 1/4 片 · 完整评测 65/65 个因子"
        ]
    );
    assert_eq!(detail.slices.len(), expected.len());
    for (actual, expected) in detail.slices.iter().zip(&expected) {
        assert_eq!(actual.factor_ids, expected.factor_ids);
        assert_eq!(actual.eval_config_hash, expected.eval_config_hash);
    }
    assert_eq!(worker.work.screens, uninterrupted.screens);
    assert_eq!(worker.work.batches, uninterrupted.batches);
    assert_eq!(worker.work.pairs, uninterrupted.pairs);
}

#[test]
fn ties_at_every_boundary_exhaust_the_pool_before_deciding_by_id() {
    let mut build = data();
    let mut spec = config(&build);
    spec.max_abs_rank_corr = None;
    spec.include_ids.clear();
    let (slices, work) = run(&mut build, &spec, true);
    assert_eq!(work.batches.iter().sum::<usize>(), 4 * N as usize);
    assert_eq!(work.requests, 0);
    let first: Vec<_> = (1..=N).filter(|id| id % 9 != 0).take(35).collect();
    for w in &slices {
        assert_eq!(w.factor_ids, first);
    }
}
