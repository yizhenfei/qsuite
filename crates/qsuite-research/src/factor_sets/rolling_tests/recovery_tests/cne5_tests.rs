use super::*;
use qsuite_core::cne5::Cne5ReturnKind;
use qsuite_factor_types::cne5::Cne5Metrics;

fn spec() -> FactorSetFilterSpec {
    serde_json::from_value(serde_json::json!({
        "sort_by": "pure_rank_ic_ann_ir_5d",
        "max_r2_total": 0.4,
        "max_r2_style": 0.3,
        "min_pure_rank_ic_ann_ir_5d": 1.0,
        "cne5_ret_kind": "c2c"
    }))
    .unwrap()
}

fn task(rolling: bool) -> Build {
    Build::configured(|store, base| {
        let mut spec = spec();
        if rolling {
            spec.rolling = base.rolling.take();
            spec.max_factors = base.max_factors;
            spec.max_abs_rank_corr = base.max_abs_rank_corr;
            spec.research.min_top5_ir_5d = Some(2.8);
        } else {
            let study = store.resolve_study(None).unwrap();
            store
                .write_tx(|tx| {
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         SELECT ?1, id, 'accepted', 'seeded', ?2, ?2 FROM factors",
                        rusqlite::params![study.id, NOW],
                    )?;
                    Ok(())
                })
                .unwrap();
            spec.eval_start = Some("2024-01-03".parse().unwrap());
            spec.eval_end = Some("2024-01-31".parse().unwrap());
            spec.min_fitness = Some(5.0);
            spec.include_ids = vec![4, 5];
        }
        *base = spec;
    })
}

fn metrics(end: &str, id: i64) -> Cne5Metrics {
    let mut m = Cne5Metrics {
        r2_total_mean: Some(0.4),
        r2_style_mean: Some(0.3),
        pure_rank_ic_ann_ir_5d: Some(match id {
            1 => 2.0,
            2 => 3.0,
            3 => 4.0,
            4 => 1.0,
            _ => 3.5,
        }),
        ic_retention_5d: Some(0.75),
    };
    match (end, id) {
        // PIT: regular exclusion, missing compulsory sort key, exempt thresholds.
        ("2024-01-31", 1) => m.r2_style_mean = Some(0.31),
        ("2024-01-31", 4) => m.pure_rank_ic_ann_ir_5d = None,
        ("2024-01-31", 5) => {
            m.r2_total_mean = Some(0.9);
            m.pure_rank_ic_ann_ir_5d = Some(-8.0);
        }
        // Rolling: evict #1, retain #3 despite failing the challenger gate.
        ("2024-01-30", 1) | ("2024-02-04", _) => m.r2_total_mean = Some(0.41),
        ("2024-01-30", 3) => m.pure_rank_ic_ann_ir_5d = Some(0.25),
        ("2024-01-30", 4) => m.pure_rank_ic_ann_ir_5d = Some(5.0),
        _ => {}
    }
    m
}

struct Worker<'a> {
    backend: &'a mut Backend,
    calls: BTreeMap<String, Vec<i64>>,
    supply: Vec<(usize, usize)>,
    corrupt: fn(&mut ScreenCne5Output),
}

impl<'a> Worker<'a> {
    fn new(backend: &'a mut Backend) -> Self {
        Worker {
            backend,
            calls: BTreeMap::new(),
            supply: vec![],
            corrupt: |_| {},
        }
    }
}

impl KernelBackend for Worker<'_> {
    fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
        if kind == ComputeKind::ScreenCne5 {
            self.supply.push((units, parallelism));
        }
    }

    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let ComputeRequest::ScreenCne5(batch) = req else {
            return self.backend.execute_request(req, stop);
        };
        batch.validate()?;
        if batch.items.len() > 2 {
            return Err(ProtoError::TooLarge);
        }
        assert_eq!(batch.ret_kind, Cne5ReturnKind::C2c);
        let end = batch.eval.end.unwrap().to_string();
        assert_eq!(end, self.backend.inner.eval_config_hash);
        if end == "2024-01-31" {
            assert_eq!(batch.eval.start.to_string(), "2024-01-03");
        }
        let ids = self.calls.entry(end.clone()).or_default();
        let mut out = ScreenCne5Output {
            eval_config_hash: end.clone(),
            ret_kind: batch.ret_kind,
            cne5_spec_hash: MANIFEST.to_owned(),
            items: batch
                .items
                .into_iter()
                .map(|(id, expr)| {
                    ids.push(id);
                    (id, compile(&expr).unwrap().expr_hash, metrics(&end, id))
                })
                .collect(),
        };
        (self.corrupt)(&mut out);
        Ok(ComputeResponse::Cne5Screened(out))
    }
}

#[test]
fn pit_screens_after_base_gate_and_requires_a_sort_key_even_for_includes() {
    let mut build = task(false);
    let mut worker = Worker::new(&mut build.backend);
    let detail = build
        .store
        .execute_study_factor_set_build_with_backend(
            build.task,
            &mut worker,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(worker.calls["2024-01-31"], [1, 2, 4, 5]);
    assert_eq!(worker.supply, [(4, 4), (0, 0)]);
    assert_eq!(detail.factor_ids, [2, 5]);
    let coverage = detail.cne5_coverage.unwrap();
    assert_eq!((coverage.candidate_count, coverage.invalid_count), (4, 1));
    assert_eq!(
        detail
            .cne5_summary
            .unwrap()
            .pure_rank_ic_ann_ir_5d
            .unwrap()
            .p50,
        -2.5
    );
    assert_eq!(detail.items[1].cne5, Some(metrics("2024-01-31", 5)));
    let reloaded = build
        .store
        .get_study_factor_set(None, detail.set.id)
        .unwrap();
    assert_eq!(reloaded, detail);
}

#[test]
fn rolling_restores_metrics_respects_retain_and_correlation_and_skips_empty_windows() {
    let mut build = task(true);
    let task = build.task;
    let mut worker = Worker::new(&mut build.backend);
    let result = build.store.execute_study_factor_set_build_with_backend(
        task,
        &mut worker,
        None,
        &mut |_, count, _| {
            if count == 2 {
                return Err(FactorServiceError::Interrupted("pause".into()));
            }
            Ok(())
        },
    );
    assert!(
        matches!(result, Err(FactorServiceError::Interrupted(_))),
        "{result:?}"
    );
    assert_eq!(worker.calls["2024-01-25"], [1, 2, 3, 4]);
    let checkpoint = build.restart().rolling_progress.unwrap();
    assert_eq!(checkpoint.completed.len(), 2);
    assert_eq!(checkpoint.completed[1].selected, [3, 2, 1]);
    let mut invalid = build.plan();
    invalid.rolling_progress.as_mut().unwrap().completed[1].cne5 = None;
    assert!(
        build
            .run_stale(invalid)
            .unwrap_err()
            .to_string()
            .contains("invalid CNE5")
    );
    let mut worker = Worker::new(&mut build.backend);
    let result = build
        .store
        .execute_study_factor_set_build_with_backend(task, &mut worker, None, &mut |_, _, _| Ok(()))
        .unwrap()
        .unwrap();
    assert_eq!(worker.calls.len(), 2);
    assert_eq!(worker.calls["2024-01-30"], [1, 2, 3, 4, 5]);
    assert_eq!(worker.calls["2024-02-04"], [1, 2, 3, 4, 5]);
    assert_eq!(result.slices.len(), 2);
    assert_eq!(result.slices[0].cne5, checkpoint.completed[1].cne5);
    assert_eq!(result.slices[0].factor_ids, [3, 2, 1]);
    let second = &result.slices[1];
    assert_eq!(second.factor_ids, [2, 3, 5]);
    let diagnostic = second.cne5.as_ref().unwrap();
    assert_eq!(diagnostic.coverage.ret_kind, Cne5ReturnKind::C2c);
    assert_eq!(diagnostic.coverage.candidate_count, 5);
    assert_eq!(diagnostic.summary.pure_rank_ic_ann_ir_5d.unwrap().p50, 3.0);
    assert_eq!(diagnostic.members.len(), 3);
    assert_eq!(diagnostic.members[&3], metrics("2024-01-30", 3));
    assert!(
        worker
            .backend
            .comparisons
            .iter()
            .any(|(_, a, b)| (*a, *b) == (4, 2))
    );
    assert_eq!(
        build.store.load_factor_set_slices(result.set.id).unwrap(),
        result.slices
    );

    // A frozen selection should reproduce the next window using the same rule
    // even with warm base reports and no live checkpoint.
    let plan = build.plan();
    let frozen = CombineRollingPlan {
        spec: plan.spec.clone(),
        slices: result.slices[..1].to_vec(),
        parent_ids: None,
        parent_snapshot: None,
    };
    let mut worker = Worker::new(&mut build.backend);
    let (continuation, _) = build_rolling_slices_with_backend(
        &build.store,
        &plan.study,
        plan.set_id,
        1,
        &frozen.spec,
        frozen.spec.rolling.as_ref().unwrap(),
        Some(&frozen),
        &frozen.slices,
        None,
        &mut worker,
        None,
        &mut |_, _, _| Ok(()),
    )
    .unwrap();
    assert_eq!(continuation.len(), 1);
    assert_eq!(continuation[0].factor_ids, second.factor_ids);
    assert_eq!(continuation[0].cne5, second.cne5);
    assert_eq!(worker.calls.len(), 2);
}

#[test]
fn cne5_rejects_mismatched_identity_and_incomplete_or_corrupt_chunks() {
    let mut build = task(false);
    let plan = build.plan();
    let compiled = compile_non_empty_candidates(&plan.candidates, &HashSet::new(), None).unwrap();
    let prepared = prepare_seed_eval(&plan.study, 1, &mut build.backend, None).unwrap();
    let failures: [fn(&mut ScreenCne5Output); 7] = [
        |out| out.eval_config_hash.push('0'),
        |out| out.ret_kind = Cne5ReturnKind::O2o,
        |out| out.items.clear(),
        |out| out.cne5_spec_hash = "0".repeat(64),
        |out| {
            if out.items[0].0 > 2 {
                out.cne5_spec_hash = "c".repeat(64);
            }
        },
        |out| out.items[0].1.clear(),
        |out| out.items[0].2.r2_total_mean = Some(f64::NAN),
    ];
    for corrupt in failures {
        let mut worker = Worker::new(&mut build.backend);
        worker.corrupt = corrupt;
        let mut items: Vec<_> = (1..=4).map(|id| mk_item(id, 1.0)).collect();
        let result = cne5_screen::evaluate(
            &mut worker,
            &plan.spec,
            &prepared,
            &compiled,
            &mut items,
            None,
            &mut |_, _, _| Ok(()),
        );
        assert!(result.is_err());
        assert_eq!(worker.supply, [(4, 4), (0, 0)]);
    }
}

#[test]
fn all_empty_windows_commit_progress_but_fail_initial_publication() {
    let mut build = Build::configured(|_, base| {
        base.sort_by = FactorSetPriority::Top5Ir5d;
        base.research.min_top5_ir_5d = Some(2.8);
        base.cne5.max_r2_total = Some(0.0);
        base.cne5.cne5_ret_kind = Some(Cne5ReturnKind::C2c);
    });
    let mut worker = Worker::new(&mut build.backend);
    let err = build
        .store
        .execute_study_factor_set_build_with_backend(
            build.task,
            &mut worker,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("must produce at least one slice"),
        "{err}"
    );
    // No incumbent in this window, so #3 fails the existing Top 5% gate first.
    assert_eq!(worker.calls["2024-01-30"], [1, 2, 4, 5]);
    let plan = build.plan();
    let completed = plan.rolling_progress.unwrap().completed;
    assert_eq!(completed.len(), 4);
    assert!(completed.iter().all(|w| w.selected.is_empty()));
    assert_eq!(
        completed[2].cne5.as_ref().unwrap().coverage.candidate_count,
        4
    );
    assert!(
        build
            .store
            .load_factor_set_slices(plan.set_id)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn rolling_includes_require_sort_key_and_quota_backfill_preserves_gates() {
    let mut build = Build::configured(|_, base| {
        base.sort_by = FactorSetPriority::PureRankIcAnnIr5d;
        base.cne5 = spec().cne5;
        base.include_ids = vec![1, 3];
        // With no intraday expressions, the final available seat goes to backfill.
        base.field_group_quotas.insert(
            FieldGroup::Intraday,
            FieldGroupQuota {
                min: Some(1),
                ..Default::default()
            },
        );
    });
    let mut worker = Worker::new(&mut build.backend);
    worker.corrupt = |out| {
        for (id, _, metrics) in &mut out.items {
            if *id == 3 {
                metrics.pure_rank_ic_ann_ir_5d = None;
            }
        }
    };
    let detail = build
        .store
        .execute_study_factor_set_build_with_backend(
            build.task,
            &mut worker,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(detail.slices.len(), 3);
    assert_eq!(detail.slices[0].factor_ids, [1, 2, 4]);
    assert_eq!(detail.slices[0].quota_shortfalls.len(), 1);
    assert_eq!(detail.slices[1].factor_ids, [1, 4, 5]);
    // #1 is exempt from R². All other candidates fail R² or the sort key.
    assert_eq!(detail.slices[2].factor_ids, [1]);
    let last = detail.slices[2].cne5.as_ref().unwrap();
    assert_eq!(last.coverage.invalid_count, 1);
    assert_eq!(last.members.len(), 1);
}

#[test]
fn holdout_reuses_the_frozen_rule_and_does_not_recompute_published_windows() {
    let mut build = Build::configured(|store, base| {
        base.sort_by = FactorSetPriority::PureRankIcAnnIr5d;
        base.cne5 = spec().cne5;
        base.rolling.as_mut().unwrap().watermark_mode = Some(RollingWatermarkMode::SliceEnd);
        store
            .update_study(
                "rolling-recovery",
                UpdateStudyInput {
                    holdout_policy: Some(HoldoutCombinePolicy::RollingContinuation),
                    segments: Some(&[
                        StudySegmentInput {
                            name: "seg1".into(),
                            start_date: "2024-01-01".into(),
                            end_date: Some("2024-02-06".into()),
                        },
                        StudySegmentInput {
                            name: "seg2".into(),
                            start_date: "2024-02-07".into(),
                            end_date: Some("2024-02-16".into()),
                        },
                    ]),
                    phases: Some(&[
                        StudyPhaseBinding {
                            phase_kind: PhaseKind::FactorScreening,
                            segment_seq: 1,
                        },
                        StudyPhaseBinding {
                            phase_kind: PhaseKind::HoldoutAudit,
                            segment_seq: 2,
                        },
                    ]),
                    ..Default::default()
                },
            )
            .unwrap();
    });
    let mut worker = Worker::new(&mut build.backend);
    let detail = build
        .store
        .execute_study_factor_set_build_with_backend(
            build.task,
            &mut worker,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    let frozen = CombineRollingPlan {
        spec: detail.set.spec.clone(),
        parent_ids: None,
        parent_snapshot: None,
        slices: detail.slices.clone(),
    };
    build
        .store
        .write_tx(|tx| {
            tx.execute(
            "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
            [build.task],
        )?;
            tx.execute(
                "UPDATE studies SET current_segment_seq=2 WHERE id=?1",
                [detail.set.study_id],
            )?;
            tx.execute(
                "UPDATE study_segments SET unlocked_at=?1 WHERE study_id=?2 AND seq=2",
                rusqlite::params![FactorService::timestamp(), detail.set.study_id],
            )?;
            Ok(())
        })
        .unwrap();
    let study = build.store.resolve_study(None).unwrap();
    let calendar = &mut build.backend.inner.calendar;
    calendar.extend((7..=16).map(|d| TradeDate::from_ymd(2024, 2, d).unwrap()));
    let mut worker = Worker::new(&mut build.backend);
    let stop = AtomicBool::new(false);
    let continued =
        extend_combine_slices(&build.store, &study, &frozen, 2, &mut worker, &stop).unwrap();
    assert!(continued.starts_with(&frozen.slices));
    assert_eq!(continued.len(), frozen.slices.len() + 2);
    let last = continued.last().unwrap();
    assert_eq!(last.segment_seq, 2);
    assert_eq!(last.factor_ids, [3, 5, 2]);
    assert_eq!(
        last.cne5.as_ref().unwrap().members[&5],
        metrics("2024-02-14", 5)
    );
    assert_eq!(worker.calls["2024-02-14"], [1, 2, 3, 4, 5]);
    worker.calls.clear();
    assert_eq!(
        extend_combine_slices(&build.store, &study, &frozen, 2, &mut worker, &stop).unwrap(),
        continued
    );
    assert!(worker.calls.is_empty());
}
