use super::*;
use qsuite_storage::tasks::TaskStore;

mod adjacent_prefetch_tests;
mod demand_tests;
mod publication_tests;

const NOW: &str = "2024-02-07T00:00:00Z";
const MANIFEST: &str = "abababababababababababababababababababababababababababababababab";

// Four windows end on Jan 20 (no eligible factors), Jan 25, Jan 30 and Feb 4.
// Keep the real streaming path, including correlation requests for each wave.
struct Backend {
    inner: RollingMockBackend,
    changed_end: Option<TradeDate>,
    comparisons: Vec<(String, i64, i64)>,
}

fn top5_ir(window: &str, factor_id: i64) -> f64 {
    if window == "2024-01-30" && factor_id == 3 {
        1.25
    } else {
        3.0
    }
}

impl KernelBackend for Backend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::PrepareSeedEval(p) = &req {
            let end = p.segment_end.unwrap();
            self.inner.eval_config_hash = if Some(end) == self.changed_end {
                format!("{end}-revised")
            } else {
                end.to_string()
            };
        }
        if let ComputeRequest::ScreenTop5(batch) = req {
            let hash = &self.inner.eval_config_hash;
            return Ok(ComputeResponse::Top5Screened(ScreenTop5Output {
                eval_config_hash: hash.clone(),
                horizon: batch.horizon,
                items: batch
                    .items
                    .into_iter()
                    .map(|(factor_id, expr)| qsuite_factor_types::eval::Top5Screen {
                        factor_id,
                        expr_hash: compile(&expr).unwrap().expr_hash,
                        ir: Some(top5_ir(hash, factor_id)),
                        ann_excess: None,
                        one_sided_turnover: None,
                    })
                    .collect(),
            }));
        }
        if let ComputeRequest::EvalGru(EvalGruRequest {
            task: GruEvalTask::CorrMatrix { queries, targets },
            ..
        }) = req
        {
            let mut pairs = Vec::new();
            for (i, &(left_id, _)) in queries.iter().enumerate() {
                let row = if targets.is_empty() {
                    &queries[i..]
                } else {
                    &targets
                };
                for &(right_id, _) in row {
                    let hash = &self.inner.eval_config_hash;
                    if left_id != right_id {
                        self.comparisons.push((hash.clone(), left_id, right_id));
                    }
                    // The first challenger fails against a retained member.
                    let conflict = hash == "2024-01-30" && (left_id, right_id) == (4, 2);
                    pairs.push(SignedCorrPair {
                        left_id,
                        right_id,
                        mean_rank_corr: Some(f64::from(left_id == right_id || conflict)),
                        overlap_days: 10,
                    });
                }
            }
            return Ok(ComputeResponse::EvalGru(Box::new(
                EvalGruResponse::CorrPairs(pairs),
            )));
        }
        let mut response = self.inner.execute_request(req, stop)?;
        if let ComputeResponse::SeedsEvaluated(out) = &mut response {
            for item in &mut out.items {
                let report = item.report.as_mut().unwrap();
                report.research.as_mut().unwrap().top5_ir_5d =
                    Some(top5_ir(&report.eval_config_hash, item.factor_id));
                let order = match report.eval_config_hash.as_str() {
                    "2024-01-30" => [4, 2, 1, 5, 3, 6],
                    "2024-02-04" => [6, 5, 1, 2, 3, 4],
                    _ => [1, 2, 3, 4, 5, 6],
                };
                let rank = order.iter().position(|&id| id == item.factor_id).unwrap();
                report.portfolio.fitness = Some((order.len() - rank) as f64);
            }
        }
        Ok(response)
    }
}

struct Build {
    store: FactorService,
    task: i64,
    backend: Backend,
    _dir: tempfile::TempDir,
}

impl Build {
    fn new() -> Self {
        Self::with_ir_gate(None)
    }

    fn with_ir_gate(min_top5_ir_5d: Option<f64>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
        let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
        let calendar: Vec<_> = (0..37)
            .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
            .collect();
        store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "rolling-recovery",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "seg1".into(),
                    start_date: calendar[0].to_string(),
                    end_date: Some(calendar[36].to_string()),
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
                set_default: true,
                ignore_discovery_watermark: false,
                holdout_policy: HoldoutCombinePolicy::default(),
            })
            .unwrap();
        for (id, expr) in [(1, "close"), (2, "open"), (3, "high"), (4, "low")] {
            assert_eq!(add_factor(&store, expr, "2024-01-25"), id);
        }
        assert_eq!(add_factor(&store, "volume", "2024-01-30"), 5);
        let created = store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: "rolling".into(),
                    description: None,
                    tags: vec![],
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    factor_ids: None,
                    spec: FactorSetFilterSpec {
                        research: ResearchFilter {
                            min_top5_ir_5d,
                            ..Default::default()
                        },
                        max_factors: Some(3),
                        max_abs_rank_corr: Some(0.7),
                        sort_by: FactorSetPriority::Fitness,
                        rolling: Some(FactorSetRollingSpec {
                            step_bars: 5,
                            window_bars: 20,
                            eval_horizon: 1,
                            head_quantile: 0.1,
                            max_replacements: Some(1),
                            auto_import_global: true,
                            watermark_mode: None,
                        }),
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        let task = created.task_id.unwrap();
        // Start with the snapshot-only checkpoint used before rolling progress existed.
        let cursor = serde_json::json!({
            "set_id": created.set.id, "segment": 1,
            "spec": serde_json::to_string(&created.set.spec).unwrap(),
        });
        store
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
                assert_eq!(claimed.task_id, task);
                TaskStore::bind_task_snapshot_in(
                    tx,
                    task,
                    claimed.run_epoch,
                    MANIFEST,
                    &cursor.to_string(),
                    NOW,
                )?;
                Ok(())
            })
            .unwrap();
        Self {
            store,
            task,
            _dir: dir,
            backend: Backend {
                inner: RollingMockBackend {
                    calendar,
                    eval_config_hash: String::new(),
                    supply_calls: vec![],
                    evaluated_ids: vec![],
                },
                changed_end: None,
                comparisons: vec![],
            },
        }
    }

    fn plan(&self) -> FactorSetBuildPlan {
        self.store.prepare_factor_set_build(self.task).unwrap()
    }

    fn restart(&self) -> FactorSetBuildPlan {
        let old = self.plan();
        self.store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET status='queued' WHERE task_id=? AND status='running'",
                    [self.task],
                )?;
                let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
                assert_eq!(claimed.task_id, self.task);
                assert_eq!(claimed.run_epoch, old.run_epoch + 1);
                let cp = TaskStore::get_checkpoint_in(tx, self.task)?.unwrap();
                assert_eq!(cp.snapshot_ref.as_deref(), Some(MANIFEST));
                assert_eq!(cp.commit_seq, old.commit_seq);
                Ok(())
            })
            .unwrap();
        old
    }

    fn run_stale(&mut self, plan: FactorSetBuildPlan) -> Result<Option<StudyFactorSetDetail>> {
        execute_rolling_factor_set(
            &self.store,
            self.task,
            plan,
            &mut self.backend,
            None,
            &mut |_, _, _| Ok(()),
        )
    }

    fn interrupt(&mut self, done: usize, phase: Option<RollingPhase>) -> RollingBuildProgress {
        let store = &self.store;
        let task = self.task;
        let result = store.execute_study_factor_set_build_with_backend(
            task,
            &mut self.backend,
            None,
            &mut |stage, count, total| {
                assert_eq!((stage, total), (ROLLING_STAGE, 4));
                if count == done {
                    let saved = store
                        .prepare_factor_set_build(task)?
                        .rolling_progress
                        .unwrap();
                    if saved.position.as_ref().map(|p| p.phase) == phase {
                        return Err(FactorServiceError::Interrupted("test stop".into()));
                    }
                }
                Ok(())
            },
        );
        assert!(
            matches!(result, Err(FactorServiceError::Interrupted(ref s)) if s == "test stop"),
            "{result:?}"
        );
        let plan = self.plan();
        let detail = store.get_study_factor_set(None, plan.set_id).unwrap();
        assert!(detail.slices.is_empty() && detail.factor_ids.is_empty());
        assert_eq!(
            (detail.set.progress_done, detail.set.progress_total),
            (done, Some(4))
        );
        let saved = plan.rolling_progress.unwrap();
        assert_eq!(saved.completed.len(), done);
        saved
    }

    fn finish(&mut self) -> StudyFactorSetDetail {
        self.store
            .execute_study_factor_set_build_with_backend(
                self.task,
                &mut self.backend,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap()
            .unwrap()
    }
}

#[test]
fn bisected_pit_and_backfill_requests_forecast_only_once_per_stream() {
    use ComputeKind::{ComputeFingerprints, EvalSeeds};
    let mut build = Build::new();
    let mut plan = build.plan();
    plan.spec = FactorSetFilterSpec::default();
    plan.candidates = [(1, "close"), (2, "open")]
        .into_iter()
        .map(|(factor_id, expr)| FactorSetBuildCandidate {
            factor_id,
            expr_toml: format!("[steps]\noutput = '{expr}'"),
            field_groups: vec![FieldGroup::Ohlcv],
        })
        .collect();
    let prepared = prepare_seed_eval(&plan.study, 1, &mut build.backend, None).unwrap();
    let backend = &mut build.backend.inner;
    let mut steps = vec![];
    let mut progress = |_: &str, done, total| {
        steps.push((done, total));
        Ok(())
    };
    let (ranked, shortfalls) = evaluate_pit_window_candidates(
        &build.store,
        backend,
        &prepared,
        &mut plan,
        false,
        None,
        &mut progress,
    )
    .unwrap();
    assert_eq!(ranked.len(), 2);
    assert!(shortfalls.is_empty());
    let compiled = compile_non_empty_candidates(&plan.candidates, &HashSet::new(), None).unwrap();
    backfill(
        &build.store,
        &plan,
        backend,
        &prepared,
        &compiled.iter().collect::<Vec<_>>(),
        None,
        &mut progress,
    )
    .unwrap();
    assert_eq!(steps, [(0, 2), (1, 2), (2, 2), (0, 2), (1, 2), (2, 2)]);
    assert_eq!(
        backend.supply_calls,
        [
            (EvalSeeds, 2, 2),
            (EvalSeeds, 0, 0),
            (ComputeFingerprints, 2, 2),
            (ComputeFingerprints, 0, 0),
        ]
    );
}

#[test]
fn waiting_for_another_set_updates_stage_without_advancing_the_checkpoint() {
    let mut build = Build::with_ir_gate(Some(2.8));
    let store = &build.store;
    let plan = build.plan();
    let peer = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "same window".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: plan.spec,
            },
        )
        .unwrap();
    let peer_task = peer.task_id.unwrap();
    store
        .write_tx(|tx| {
            assert_eq!(
                TaskStore::claim_next_task_in(tx, 2, NOW)?.unwrap().task_id,
                peer_task
            );
            Ok(())
        })
        .unwrap();
    let mut worker = Backend {
        inner: RollingMockBackend {
            calendar: build.backend.inner.calendar.clone(),
            eval_config_hash: String::new(),
            supply_calls: vec![],
            evaluated_ids: vec![],
        },
        changed_end: None,
        comparisons: vec![],
    };
    let stop = AtomicBool::new(false);
    let mut before = None;
    let mut on_peer = |_: &str, done, total| {
        let state = store.prepare_factor_set_build(peer_task)?;
        let progress = state.rolling_progress.unwrap();
        if done == 1 && progress.current.is_some() {
            let detail = store.get_study_factor_set(None, peer.set.id)?;
            let checkpoint = (state.commit_seq, progress);
            if let Some(expected) = &before {
                assert_eq!(&checkpoint, expected);
                assert_eq!((done, total), (1, 4));
                assert_eq!(
                    detail.set.build_stage.as_deref(),
                    Some("第 2/4 片 · 等待同窗评测")
                );
                stop.store(true, Ordering::Release);
            } else {
                before = Some(checkpoint);
            }
        }
        Ok(())
    };
    // Start the second task during the first one's initial screening callback.
    let result = store
        .execute_study_factor_set_build_with_backend(
            build.task,
            &mut build.backend,
            None,
            &mut |_, done, _| {
                if done == 1
                    && !stop.load(Ordering::Acquire)
                    && store
                        .get_study_factor_set(None, plan.set_id)?
                        .set
                        .build_stage
                        .unwrap()
                        .contains("初筛")
                {
                    let outcome = store.execute_study_factor_set_build_with_backend(
                        peer_task,
                        &mut worker,
                        Some(&stop),
                        &mut on_peer,
                    );
                    assert!(matches!(outcome, Err(FactorServiceError::Interrupted(_))));
                }
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
    assert!(stop.load(Ordering::Acquire));
    assert!(worker.inner.evaluated_ids.is_empty());
    assert_eq!(result.slices.len(), 3);
    let resumed = store
        .execute_study_factor_set_build_with_backend(
            peer_task,
            &mut worker,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert!(worker.inner.evaluated_ids.is_empty());
    assert_eq!(resumed.factor_ids, result.factor_ids);
    assert_eq!(resumed.items, result.items);
}

#[test]
fn early_rejection_preserves_current_window_metrics_for_dropped_members() {
    let mut build = Build::with_ir_gate(Some(2.8));
    let result = build.finish();
    assert_eq!(result.slices.len(), 3);
    assert_eq!(result.slices[0].factor_ids, [1, 2, 3]);
    let slice = build
        .store
        .get_study_factor_set_slice(None, result.set.id, result.slices[1].slice_seq)
        .unwrap();
    assert_eq!(slice.slice.factor_ids, [2, 1, 5]);
    assert_eq!(slice.added_ids, [5]);
    assert_eq!(slice.dropped_ids, [3]);
    assert_eq!(slice.dropped_items[0].factor_id, 3);
    assert_eq!(slice.dropped_items[0].research.top5_ir_5d, Some(1.25));
    assert_eq!(slice.dropped_items[0].fitness, Some(2.0));
}

#[test]
fn resumes_retention_and_rejected_fill_without_replaying_pairs() {
    let mut build = Build::new();
    let saved = build.interrupt(2, Some(RollingPhase::Retain));
    assert!(saved.completed[0].eval_config_hash.is_none());
    assert!(saved.completed[0].selected.is_empty());
    assert_eq!(saved.completed[1].selected, [1, 2, 3]);
    assert_eq!(saved.current.unwrap().selected, [2, 1]);
    assert_eq!(saved.position.unwrap().next, 3);
    let seq = build.plan().commit_seq;

    build.restart();
    let saved = build.interrupt(2, Some(RollingPhase::Fill));
    assert_eq!(saved.position.unwrap().next, 1);
    assert_eq!(saved.current.unwrap().selected, [2, 1]);
    assert_eq!(build.plan().commit_seq, seq + 1);

    build.restart();
    let mut result = build.finish();
    let mut clean = Build::new();
    let mut expected = clean.finish();
    assert_eq!(build.backend.comparisons, clean.backend.comparisons);
    assert_eq!(
        build.backend.inner.evaluated_ids,
        clean.backend.inner.evaluated_ids
    );
    assert_eq!(result.slices.len(), 3);
    for slice in result.slices.iter_mut().chain(&mut expected.slices) {
        slice.created_at.clear();
    }
    assert_eq!(result.slices, expected.slices);
    assert_eq!(result.items, expected.items);
    assert_eq!(result.slices[0].slice_seq, 1);
    assert_eq!(result.slices[1].factor_ids, [2, 1, 5]);
    assert_eq!(result.slices[1].replaced_count, 1);
    assert_eq!(result.slices[1].jaccard_prev, Some(0.5));
    assert_eq!(result.slices[2].factor_ids, [5, 1, 2]);
    assert_eq!(result.slices[2].jaccard_prev, Some(1.0));
    assert_eq!(result.factor_ids, [5, 1, 2, 3]);
}

#[test]
fn late_epoch_cannot_advance_a_wave_or_publish_the_completed_prefix() {
    let mut build = Build::new();
    let saved = build.interrupt(2, Some(RollingPhase::Retain));
    let stale = build.restart();
    let current = build.plan();
    let seq = current.commit_seq;
    for (epoch, commit) in [(current.run_epoch, Some(seq)), (stale.run_epoch, None)] {
        let wrote = build
            .store
            .record_rolling_progress(build.task, epoch, commit, 4, "stale", &saved)
            .unwrap();
        assert!(!wrote);
    }
    assert!(matches!(
        build.run_stale(stale),
        Err(FactorServiceError::Interrupted(_))
    ));
    let after = build.plan();
    assert_eq!(after.commit_seq, seq);
    assert_eq!(after.rolling_progress, Some(saved));
    let detail = build
        .store
        .get_study_factor_set(None, current.set_id)
        .unwrap();
    assert!(detail.set.build_stage.unwrap().contains("在位留存"));

    let finished = build.interrupt(4, None);
    assert!(finished.current.is_none());
    let stale = build.restart();
    let last_seq = stale.commit_seq;
    build.backend.comparisons.clear();
    build.backend.inner.evaluated_ids.clear();
    assert!(build.run_stale(stale).unwrap().is_none());
    let detail = build
        .store
        .get_study_factor_set(None, current.set_id)
        .unwrap();
    assert!(detail.slices.is_empty() && detail.factor_ids.is_empty());
    let published = build.finish();
    assert_eq!(published.slices.len(), 3);
    assert_eq!(published.factor_ids, [5, 1, 2, 3]);
    assert_eq!(build.plan().commit_seq, last_seq);
    assert!(build.backend.comparisons.is_empty());
    assert!(build.backend.inner.evaluated_ids.is_empty());
}

#[test]
fn failed_retry_publishes_a_complete_prefix_without_recomputing_any_pair() {
    use qsuite_storage::tasks::{TaskKind, TaskPriority};

    let mut build = Build::new();
    let completed = build.interrupt(4, None);
    let source = build.task;
    let plan = build.plan();
    build.task = build
        .store
        .write_tx(|tx| {
            tx.execute("UPDATE tasks SET status='failed' WHERE task_id=?", [source])?;
            let retry = TaskStore::create_task_in(
                tx,
                TaskKind::FactorSet,
                "retry",
                Some(plan.study.id),
                TaskPriority::Normal,
                Some(source),
                NOW,
            )?;
            tx.execute(
                "INSERT INTO study_factor_set_tasks(task_id,study_id,set_id,segment_seq)
             SELECT ?,study_id,set_id,segment_seq FROM study_factor_set_tasks WHERE task_id=?",
                [retry, source],
            )?;
            let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            assert_eq!(claimed.task_id, retry);
            Ok(retry)
        })
        .unwrap();
    assert_eq!(build.plan().rolling_progress.as_ref(), Some(&completed));
    build.backend.comparisons.clear();
    build.backend.inner.evaluated_ids.clear();
    let detail = build.finish();
    assert_eq!(detail.slices.len(), 3);
    assert_eq!(
        (detail.set.progress_done, detail.set.progress_total),
        (4, Some(4))
    );
    assert!(build.backend.comparisons.is_empty());
    assert!(build.backend.inner.evaluated_ids.is_empty());
    let own = build.plan();
    assert_eq!(own.commit_seq, 1);
    assert_eq!(own.rolling_progress, Some(completed));
}

#[test]
fn invalid_checkpoint_members_and_out_of_range_windows_are_never_published() {
    let mut build = Build::new();
    let completed = build.interrupt(4, None);
    for invalid_ids in [vec![1, 1], vec![999]] {
        let mut plan = build.plan();
        plan.rolling_progress.as_mut().unwrap().completed[1].selected = invalid_ids;
        assert!(
            matches!(build.run_stale(plan), Err(FactorServiceError::InvalidInput(s)) if s.contains("checkpoint members"))
        );
    }
    let mut plan = build.plan();
    plan.rolling_progress
        .as_mut()
        .unwrap()
        .completed
        .push(completed.completed[0].clone());
    let set = plan.set_id;
    assert!(
        matches!(build.run_stale(plan), Err(FactorServiceError::InvalidInput(s)) if s.contains("window plan"))
    );
    assert!(
        build
            .store
            .get_study_factor_set(None, set)
            .unwrap()
            .slices
            .is_empty()
    );
}

#[test]
fn new_import_is_eligible_only_in_unstarted_windows() {
    let mut build = Build::new();
    let saved = build.interrupt(2, Some(RollingPhase::Fill));
    assert_eq!(saved.current.unwrap().last_candidate_id, 5);
    // Its discovery watermark would even qualify it for the completed empty window.
    let new_id = add_factor(&build.store, "close / open", "2024-01-01");
    assert_eq!(new_id, 6);
    build.restart();
    build.backend.inner.evaluated_ids.clear();
    let detail = build.finish();
    assert_eq!(build.backend.inner.evaluated_ids, [1, 2, 3, 4, 5, 6]);
    assert_eq!(detail.slices.len(), 3);
    assert_eq!(detail.slices[1].factor_ids, [2, 1, 5]);
    assert_eq!(detail.slices[2].factor_ids, [5, 1, 6]);
    assert_eq!(detail.slices[2].replaced_count, 1);
    assert_eq!(detail.slices[2].jaccard_prev, Some(0.5));
    let state = build.plan().rolling_progress.unwrap();
    assert_eq!(state.completed[..2], saved.completed);
    assert_eq!(state.completed[2].last_candidate_id, 5);
    assert_eq!(state.completed[3].last_candidate_id, 6);
}

#[test]
fn changed_watermark_invalidates_only_the_affected_suffix() {
    let mut build = Build::new();
    let saved = build.interrupt(4, None);
    assert_eq!(saved.completed[2].selected, [2, 1, 5]);
    // Factor 5 remains eligible in the last window but loses its incumbent status.
    build
        .store
        .write_tx(|tx| {
            assert_eq!(
                tx.execute(
                    "UPDATE factors SET discovery_end_date='2024-02-01' WHERE id=5",
                    []
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    build.restart();
    build.backend.comparisons.clear();
    build.backend.inner.evaluated_ids.clear();
    let detail = build.finish();
    let state = build.plan().rolling_progress.unwrap();
    assert_eq!(state.completed[..2], saved.completed[..2]);
    assert_eq!(detail.slices[1].factor_ids, [2, 1, 3]);
    assert_eq!(detail.slices[2].factor_ids, [1, 2, 5]);
    assert_eq!(detail.slices[2].replaced_count, 1);
    assert!(build.backend.inner.evaluated_ids.is_empty());
    // Eligibility changed in the suffix, but every required coefficient was
    // already compared on the same snapshot before the restart.
    assert_ne!(
        state.completed[2].input_digest,
        saved.completed[2].input_digest
    );
    assert!(build.backend.comparisons.is_empty());
}

#[test]
fn changed_current_eval_hash_discards_saved_selection() {
    let mut build = Build::new();
    let saved = build.interrupt(2, Some(RollingPhase::Fill));
    build.backend.changed_end = Some("2024-01-30".parse().unwrap());
    build.restart();
    let detail = build.finish();
    assert_eq!(detail.slices[1].eval_config_hash, "2024-01-30-revised");
    assert_eq!(detail.slices[1].factor_ids, [1, 2, 3]);
    let state = build.plan().rolling_progress.unwrap();
    assert_eq!(state.completed[..2], saved.completed);
    assert_eq!(state.plan_digest, saved.plan_digest);
}

#[test]
fn changed_completed_eval_hash_invalidates_the_affected_suffix() {
    let mut build = Build::new();
    build.interrupt(4, None);
    // Same calendar and factor IDs, only the third window hash changes.
    build.backend.changed_end = Some("2024-01-30".parse().unwrap());
    build.restart();
    let detail = build.finish();
    assert_eq!(detail.slices[1].eval_config_hash, "2024-01-30-revised");
    assert_eq!(detail.slices[1].factor_ids, [1, 2, 3]);
    assert_eq!(detail.slices[2].factor_ids, [1, 2, 5]);
}

#[test]
fn changed_ranking_restarts_retention_even_with_the_same_candidates_and_hash() {
    let mut build = Build::new();
    let saved = build.interrupt(2, Some(RollingPhase::Fill));
    // A corrected cached score moves the previously dropped incumbent to first place.
    build.store.write_tx(|tx| {
        let rows = tx.execute(
            "UPDATE factor_evals SET fitness=10 WHERE factor_id=3 AND eval_config_hash='2024-01-30'",
            [],
        )?;
        assert_eq!(rows, 1);
        Ok(())
    }).unwrap();
    build.restart();
    let revised = build.interrupt(2, Some(RollingPhase::Retain));
    let current = revised.current.unwrap();
    let prior = saved.current.unwrap();
    assert_eq!(current.input_digest, prior.input_digest);
    assert_eq!(current.eval_config_hash, prior.eval_config_hash);
    assert_ne!(
        revised.position.unwrap().ranking_digest,
        saved.position.unwrap().ranking_digest
    );
    assert_eq!(current.selected, [3, 2]);
}

#[test]
fn changed_calendar_replans_before_validating_the_old_window_count() {
    let mut build = Build::new();
    let saved = build.interrupt(4, None);
    build.backend.inner.calendar.remove(1);
    build.restart();
    let detail = build.finish();
    let revised = build.plan().rolling_progress.unwrap();
    assert_ne!(revised.plan_digest, saved.plan_digest);
    assert_eq!(revised.completed.len(), 3);
    assert_eq!(detail.set.progress_done, 3);
    assert_eq!(detail.set.progress_total, Some(3));
    assert_eq!(detail.slices.len(), 2);
    assert_eq!(detail.slices[0].window_end, "2024-01-26");
    assert_eq!(detail.slices[1].window_end, "2024-01-31");
}

struct ScenarioBackend {
    calendar: Vec<TradeDate>,
    slice0_end: TradeDate,
    current_end: TradeDate,
}

impl ScenarioBackend {
    fn metrics(&self, factor_id: i64, is_slice0: bool) -> (f64, f64, f64, f64, f64) {
        // Returns (top5_ir_5d, top5_ann_excess_5d, rank_ic_ir_5d, custom_head_ann_excess, fitness)
        if is_slice0 {
            if factor_id <= 30 {
                (3.0, 0.25, 0.5, 0.25, (101 - factor_id) as f64)
            } else if factor_id <= 45 {
                (3.0, 0.25, 0.5, 0.25, (81 - factor_id) as f64)
            } else {
                (1.0, 0.05, 0.1, 0.05, 1.0)
            }
        } else if factor_id <= 3 {
            // 3 incumbents pass full challenger gate
            (3.0, 0.25, 0.5, 0.25, (100 - factor_id) as f64)
        } else if factor_id <= 21 {
            // 18 incumbents pass hygiene + net_head_excess > 0, fail challenger gate
            (1.5, 0.05, 0.1, 0.05, (90 - factor_id) as f64)
        } else if factor_id <= 30 {
            // 9 incumbents fail net_head_excess <= 0
            (1.0, 0.001, 0.05, 0.001, 5.0)
        } else if factor_id <= 45 {
            // 15 strong challengers pass full challenger gate
            (3.2, 0.28, 0.6, 0.28, (200 - factor_id) as f64)
        } else {
            // 5 weak challengers fail challenger gate
            (1.2, 0.05, 0.1, 0.05, 10.0)
        }
    }
}

impl KernelBackend for ScenarioBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        match req {
            ComputeRequest::PrepareSeedEval(p) => {
                let end = p
                    .segment_end
                    .unwrap_or_else(|| *self.calendar.last().unwrap());
                self.current_end = end;
                Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                    eval: EvalConfig::new(end),
                    resolved_end: end,
                    eval_config_hash: end.to_string(),
                    fp_config_hash: "fp-scenario".into(),
                    panel_scope: "scope-scenario".into(),
                    calendar_dates: self.calendar.iter().map(ToString::to_string).collect(),
                }))
            }
            ComputeRequest::ScreenTop5(batch) => {
                let is_slice0 = self.current_end == self.slice0_end;
                let items = batch
                    .items
                    .into_iter()
                    .map(|(factor_id, expr)| {
                        let (ir, ann_excess, _, _, _) = self.metrics(factor_id, is_slice0);
                        qsuite_factor_types::eval::Top5Screen {
                            factor_id,
                            expr_hash: compile(&expr).unwrap().expr_hash,
                            ir: Some(ir),
                            ann_excess: Some(ann_excess),
                            one_sided_turnover: Some(0.1),
                        }
                    })
                    .collect();
                Ok(ComputeResponse::Top5Screened(ScreenTop5Output {
                    eval_config_hash: self.current_end.to_string(),
                    horizon: batch.horizon,
                    items,
                }))
            }
            ComputeRequest::EvalSeeds(batch) => {
                let is_slice0 = self.current_end == self.slice0_end;
                let end = self.current_end;
                let ic = qsuite_factor_types::eval::IcSummary {
                    periods: 10,
                    mean: Some(0.05),
                    std: Some(0.05),
                    ir: Some(1.0),
                    annualized_ir: Some(2.0),
                    t_stat: Some(3.0),
                    win_rate: Some(0.6),
                };
                let items = batch
                    .items
                    .into_iter()
                    .map(|item| {
                        let (top5_ir, top5_ex, rank_ic_ir, custom_ex, fitness) =
                            self.metrics(item.factor_id, is_slice0);
                        let checked = compile(&item.expr_toml).unwrap();
                        EvalSeedResult {
                            factor_id: item.factor_id,
                            report: Some(qsuite_factor_types::eval::FactorEvalReport {
                                scope_coverage: None,
                                research: Some(ResearchMetrics {
                                    top5_ir_5d: Some(top5_ir),
                                    top5_ann_excess_5d: Some(top5_ex),
                                    top5_one_sided_turnover_5d: Some(0.1),
                                    rank_ic_ir_5d: Some(rank_ic_ir),
                                    coverage: Some(0.9),
                                    tie_ratio: Some(0.05),
                                    custom_head_ann_excess: Some(custom_ex),
                                    custom_head_one_sided_turnover: Some(0.1),
                                    ..Default::default()
                                }),
                                expr_hash: checked.expr_hash,
                                eval_config_hash: end.to_string(),
                                param_overrides_json: "{}".into(),
                                config: qsuite_factor_types::eval::EvalSummaryConfig {
                                    start_date: self.calendar[0],
                                    end_date: end,
                                    data_latest_date: end,
                                    trading_days: 10,
                                    warmup_days: 0,
                                    universe: "all-stock".into(),
                                    benchmark: "000300.SH".into(),
                                    min_list_days: 0,
                                    neutralize: NeutralizeMode::None,
                                    exec_price: ExecPriceMode::Open,
                                    fee_bps: 0.0,
                                    truncation: 0.08,
                                    decay: 0,
                                    booksize: 10_000_000.0,
                                    ic_horizon: 1,
                                    quantiles: false,
                                },
                                ic: ic.clone(),
                                rank_ic: ic.clone(),
                                portfolio: qsuite_factor_types::eval::PortfolioMetrics {
                                    excess_pnl: 1.0,
                                    total_excess_return: 0.1,
                                    ann_excess_return: 0.2,
                                    ann_raw_return: 0.2,
                                    ann_excess_vol: Some(0.1),
                                    ir: Some(1.5),
                                    max_drawdown: 0.05,
                                    max_dd_days: 2,
                                    calmar: Some(2.0),
                                    win_days_ratio: 0.6,
                                    fitness: Some(fitness),
                                    avg_long_count: 50.0,
                                    avg_pool_count: 100.0,
                                    one_sided_turnover: Some(0.1),
                                    two_sided_turnover: Some(0.2),
                                    margin_bps: Some(10.0),
                                },
                                constraints: qsuite_factor_types::eval::ConstraintStats::default(),
                                monthly_breakdown: Vec::new(),
                                yearly_breakdown: Vec::new(),
                                quantiles: None,
                                daily: Vec::new(),
                                ic_series: Vec::new(),
                            }),
                            fingerprint: None,
                        }
                    })
                    .collect();
                Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
                    panel_scope: "scope-scenario".into(),
                    items,
                    meta: ContextMeta {
                        warmup_days: 0,
                        panel_scope: "scope-scenario".into(),
                        fp_config_hash: "fp-scenario".into(),
                        expected_dims: (1, 1),
                    },
                    blobs: Vec::new(),
                }))
            }
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { queries, targets },
                ..
            }) => {
                let mut pairs = Vec::new();
                for (i, &(left_id, _)) in queries.iter().enumerate() {
                    let row = if targets.is_empty() {
                        &queries[i..]
                    } else {
                        &targets
                    };
                    for &(right_id, _) in row {
                        pairs.push(SignedCorrPair {
                            left_id,
                            right_id,
                            mean_rank_corr: Some(if left_id == right_id { 1.0 } else { 0.1 }),
                            overlap_days: 10,
                        });
                    }
                }
                Ok(ComputeResponse::EvalGru(Box::new(
                    EvalGruResponse::CorrPairs(pairs),
                )))
            }
            _ => Err(ProtoError::Invalid(
                "unexpected request in scenario backend",
            )),
        }
    }
}

fn setup_scenario_build() -> (tempfile::TempDir, FactorService, i64, ScenarioBackend) {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    // window_bars = 20, eval_horizon = 5, step_bars = 5 -> Slice 0 eff idx 25 (end 19), Slice 1 eff idx 30 (end 24).
    let calendar: Vec<_> = (0..31)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "rolling-dual-layer-e2e",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: calendar[0].to_string(),
                end_date: Some(calendar[30].to_string()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    for i in 1..=50 {
        let id = add_factor(&store, &format!("close + open * {i}"), "2024-01-01");
        assert_eq!(id, i);
    }
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "rolling-scenario".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: FactorSetFilterSpec {
                    research: ResearchFilter {
                        min_top5_ir_5d: Some(2.35),
                        min_rank_ic_ir_5d: Some(0.25),
                        min_coverage: Some(0.7),
                        ..Default::default()
                    },
                    min_net_top5_excess_5d: Some(0.10),
                    round_trip_cost_bps: Some(35.0),
                    max_factors: Some(30),
                    max_abs_rank_corr: Some(0.55),
                    sort_by: FactorSetPriority::Fitness,
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 5,
                        window_bars: 20,
                        eval_horizon: 5,
                        head_quantile: 0.05,
                        max_replacements: Some(8),
                        auto_import_global: true,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let task = created.task_id.unwrap();
    let cursor = serde_json::json!({
        "set_id": created.set.id, "segment": 1,
        "spec": serde_json::to_string(&created.set.spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                task,
                claimed.run_epoch,
                MANIFEST,
                &cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();
    let backend = ScenarioBackend {
        slice0_end: calendar[19],
        current_end: calendar[19],
        calendar,
    };
    (dir, store, task, backend)
}

#[test]
fn dual_layer_hysteresis_end_to_end_prevents_seat_collapse_and_resumes_bit_exact() {
    let (_dir_clean, store_clean, task_clean, mut backend_clean) = setup_scenario_build();
    let mut expected = store_clean
        .execute_study_factor_set_build_with_backend(
            task_clean,
            &mut backend_clean,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(expected.slices.len(), 2);
    assert_eq!(expected.slices[0].factor_ids, (1..=30).collect::<Vec<_>>());
    let mut want_slice1: Vec<i64> = (1..=21).collect();
    want_slice1.extend(31..=39);
    assert_eq!(expected.slices[1].factor_ids, want_slice1);
    assert_eq!(expected.slices[1].replaced_count, 9);

    // Interrupt during Retain, restart, interrupt during Fill, restart, and finish.
    let (_dir, store, task, mut backend) = setup_scenario_build();
    for stop_phase in [RollingPhase::Retain, RollingPhase::Fill] {
        let res = store.execute_study_factor_set_build_with_backend(
            task,
            &mut backend,
            None,
            &mut |_stage, done, total| {
                assert_eq!(total, 2);
                if done == 1 {
                    let saved = store
                        .prepare_factor_set_build(task)?
                        .rolling_progress
                        .unwrap();
                    if saved.position.as_ref().map(|p| p.phase) == Some(stop_phase) {
                        return Err(FactorServiceError::Interrupted("stop-phase".into()));
                    }
                }
                Ok(())
            },
        );
        assert!(matches!(res, Err(FactorServiceError::Interrupted(ref s)) if s == "stop-phase"));
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET status='queued' WHERE task_id=? AND status='running'",
                    [task],
                )?;
                TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
                Ok(())
            })
            .unwrap();
    }
    let mut resumed = store
        .execute_study_factor_set_build_with_backend(
            task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    for slice in resumed.slices.iter_mut().chain(&mut expected.slices) {
        slice.created_at.clear();
    }
    assert_eq!(resumed.slices, expected.slices);
    assert_eq!(resumed.factor_ids, expected.factor_ids);
}

// Run the speculative branch to completion before letting selection advance.
// This forces the largest possible lead without depending on thread scheduling.
struct Ahead<'a> {
    front: &'a mut Backend,
    next: &'a mut Backend,
    cancel: bool,
}

impl KernelBackend for Ahead<'_> {
    fn with_prefetch(
        &mut self,
        stop: &AtomicBool,
        foreground: &mut dyn FnMut(&mut dyn KernelBackend) -> bool,
        prefetch: &mut PrefetchCallback<'_>,
    ) {
        prefetch(
            self.next,
            &AtomicBool::new(self.cancel || stop.load(Ordering::Acquire)),
        );
        foreground(self.front);
    }

    fn execute_request(
        &mut self,
        request: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        self.front.execute_request(request, stop)
    }
}

#[test]
fn prefetch_defers_incumbent_backfill_and_keeps_future_imports_visible_on_resume() {
    let mut build = Build::with_ir_gate(Some(2.8));
    let mut other = Build::new();
    let store = &build.store;
    let task = build.task;
    let result = store.execute_study_factor_set_build_with_backend(
        task,
        &mut Ahead {
            front: &mut build.backend,
            next: &mut other.backend,
            cancel: false,
        },
        None,
        &mut |_, done, _| {
            if done == 2 {
                return Err(FactorServiceError::Interrupted(
                    "pause before next window".into(),
                ));
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(FactorServiceError::Interrupted(_))));
    let saved = build.plan().rolling_progress.unwrap();
    assert_eq!(saved.completed.len(), 2);
    assert!(saved.current.is_none() && saved.position.is_none());
    assert_eq!(saved.completed[1].selected, [1, 2, 3]);
    // The early screen rejected 3. Only the foreground knows it was selected.
    assert_eq!(other.backend.inner.evaluated_ids, [1, 2, 4, 5]);
    assert_eq!(add_factor(store, "close / open", "2024-01-30"), 6);
    build.restart();
    build.backend.inner.evaluated_ids.clear();
    let actual = build.finish();
    assert_eq!(build.backend.inner.evaluated_ids, [3, 6, 1, 2, 3, 4, 5, 6]);
    let slice = build
        .store
        .get_study_factor_set_slice(None, actual.set.id, actual.slices[1].slice_seq)
        .unwrap();
    assert_eq!(slice.dropped_items[0].factor_id, 3);
    assert_eq!(slice.dropped_items[0].research.top5_ir_5d, Some(1.25));
    let mut serial = Build::with_ir_gate(Some(2.8));
    add_factor(&serial.store, "close / open", "2024-01-30");
    let expected = serial.finish();
    assert_eq!(actual.items, expected.items);
    assert_eq!(actual.factor_ids, expected.factor_ids);
    assert_eq!(
        build.plan().rolling_progress.unwrap().completed,
        serial.plan().rolling_progress.unwrap().completed
    );
}

#[test]
fn cancelled_or_successful_prefetch_does_not_change_selection() {
    for cancel in [false, true] {
        let mut build = Build::new();
        let mut other = Build::new();
        let mut serial = Build::new();
        let expected = serial.finish();
        let mut next = Ahead {
            front: &mut build.backend,
            next: &mut other.backend,
            cancel,
        };
        let got = build
            .store
            .execute_study_factor_set_build_with_backend(
                build.task,
                &mut next,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(got.factor_ids, expected.factor_ids);
        if cancel {
            assert_eq!(
                next.front.inner.evaluated_ids,
                serial.backend.inner.evaluated_ids
            );
            assert!(next.next.inner.evaluated_ids.is_empty());
        } else {
            assert_eq!(next.front.inner.evaluated_ids, [1, 2, 3, 4]);
            assert_eq!(
                next.next.inner.evaluated_ids,
                [1, 2, 3, 4, 5, 1, 2, 3, 4, 5]
            );
        }
        assert_eq!(build.backend.comparisons, serial.backend.comparisons);
        assert_eq!(
            build.plan().rolling_progress.unwrap().completed,
            serial.plan().rolling_progress.unwrap().completed
        );
    }
}

#[test]
fn rolling_slice_prefilters_field_groups_and_persists_slice_counts_and_shortfalls() {
    use qsuite_factor::FieldGroup;
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let calendar: Vec<_> = (0..37)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "rolling-fg",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: calendar[0].to_string(),
                end_date: Some(calendar[36].to_string()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    // Seed 5 factors across ohlcv, intraday, fundamental, event.
    let f_o1 = add_factor(&store, "close", "2024-01-25");
    let f_o2 = add_factor(&store, "open", "2024-01-25");
    let f_id = add_factor(&store, "id_ret_first30m", "2024-01-25");
    let f_fund = add_factor(&store, "fin_roe", "2024-01-25");
    let f_evt = add_factor(&store, "evt_holder_num", "2024-01-25");

    let mut quotas = BTreeMap::new();
    quotas.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(1),
            ..Default::default()
        },
    );
    quotas.insert(
        FieldGroup::Intraday,
        FieldGroupQuota {
            min: Some(1),
            ..Default::default()
        },
    );
    quotas.insert(
        FieldGroup::Fundamental,
        FieldGroupQuota {
            min: Some(2), // infeasible: only 1 fundamental factor exists
            ..Default::default()
        },
    );
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "rolling-quotas".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: FactorSetFilterSpec {
                    exclude_field_groups: vec![FieldGroup::Event],
                    field_group_quotas: quotas,
                    max_factors: Some(3),
                    max_abs_rank_corr: Some(0.7),
                    sort_by: FactorSetPriority::Fitness,
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 5,
                        window_bars: 20,
                        eval_horizon: 1,
                        head_quantile: 0.1,
                        max_replacements: Some(1),
                        auto_import_global: true,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let task = created.task_id.unwrap();
    let cursor = serde_json::json!({
        "set_id": created.set.id, "segment": 1,
        "spec": serde_json::to_string(&created.set.spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                task,
                claimed.run_epoch,
                MANIFEST,
                &cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();

    let mut backend = Backend {
        inner: RollingMockBackend {
            calendar,
            eval_config_hash: String::new(),
            supply_calls: vec![],
            evaluated_ids: vec![],
        },
        changed_end: None,
        comparisons: vec![],
    };
    let detail = store
        .execute_study_factor_set_build_with_backend(
            task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();

    // Event factor was pre-filtered BEFORE worker evaluation!
    assert!(!backend.inner.evaluated_ids.contains(&f_evt));
    assert!(!detail.slices.is_empty());
    for slice in &detail.slices {
        assert_eq!(slice.factor_ids.len(), 3);
        assert!(slice.factor_ids.contains(&f_id));
        assert!(slice.factor_ids.contains(&f_fund));
        assert!(!slice.factor_ids.contains(&f_evt));
        // Only 1 of f_o1/f_o2 admitted due to ohlcv.max=1.
        assert_eq!(
            usize::from(slice.factor_ids.contains(&f_o1))
                + usize::from(slice.factor_ids.contains(&f_o2)),
            1
        );
        assert_eq!(slice.field_group_counts.get(&FieldGroup::Ohlcv), Some(&1));
        assert_eq!(
            slice.field_group_counts.get(&FieldGroup::Intraday),
            Some(&1)
        );
        assert_eq!(
            slice.field_group_counts.get(&FieldGroup::Fundamental),
            Some(&1)
        );
        assert_eq!(
            slice.quota_shortfalls,
            vec![FieldGroupQuotaShortfall {
                field_group: FieldGroup::Fundamental,
                required_min: 2,
                actual_count: 1,
            }]
        );
    }
    assert_eq!(detail.quota_shortfalls.len(), 1);
    let slice_detail = store
        .get_study_factor_set_slice(None, created.set.id, detail.slices[0].slice_seq)
        .unwrap();
    assert_eq!(
        slice_detail.slice.quota_shortfalls,
        detail.slices[0].quota_shortfalls
    );
    assert_eq!(
        slice_detail.slice.field_group_counts,
        detail.slices[0].field_group_counts
    );
}

#[test]
fn exact_orthogonal_and_pit_with_field_group_quotas_backfill_and_resume() {
    use qsuite_factor::FieldGroup;
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let calendar: Vec<_> = (0..37)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "exact-orth-quotas",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: calendar[0].to_string(),
                end_date: Some(calendar[36].to_string()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    let f_o1 = add_factor(&store, "close", "2024-01-10");
    let f_o2 = add_factor(&store, "open", "2024-01-10");
    let f_id = add_factor(&store, "id_vol", "2024-01-10");
    let f_fund = add_factor(&store, "fin_roe", "2024-01-10");
    let f_flow = add_factor(&store, "mf_net_amount", "2024-01-10");
    let f_flow2 = add_factor(&store, "margin_balance", "2024-01-10");
    for (fid, fitness) in [
        (f_o1, 6.0),
        (f_o2, 5.0),
        (f_flow, 4.0),
        (f_flow2, 3.5),
        (f_id, 3.0),
        (f_fund, 2.0),
    ] {
        store
            .attach_factor_to_study(study.id, fid, StudyFactorOrigin::Manual)
            .unwrap();
        let db = store.write_tx(|tx| {
            tx.execute(
                "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                 VALUES(?1,'h_stat','cn_a','1d',0.0,'2024-02-06','2024-01-01','2024-02-06',30,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,2.0,?2,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z')",
                rusqlite::params![fid, fitness],
            )?;
            let eval_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                rusqlite::params![study.id, fid, eval_id],
            )?;
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                rusqlite::params![study.id, fid],
            )?;
            Ok(())
        });
        db.unwrap();
    }

    let mut quotas = BTreeMap::new();
    quotas.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(1),
            ..Default::default()
        },
    );
    quotas.insert(
        FieldGroup::Intraday,
        FieldGroupQuota {
            min: Some(1),
            ..Default::default()
        },
    );
    quotas.insert(
        FieldGroup::Fundamental,
        FieldGroupQuota {
            min: Some(2), // infeasible: triggers deferred backfill of f_flow
            ..Default::default()
        },
    );
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "orth-quotas".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: FactorSetFilterSpec {
                    exact_orthogonal: true,
                    max_abs_rank_corr: Some(0.7),
                    max_factors: Some(4),
                    sort_by: FactorSetPriority::Fitness,
                    include_ids: vec![f_o1],
                    field_group_quotas: quotas.clone(),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let task = created.task_id.unwrap();
    let cursor = serde_json::json!({
        "set_id": created.set.id, "segment": 1,
        "spec": serde_json::to_string(&created.set.spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                task,
                claimed.run_epoch,
                MANIFEST,
                &cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();

    let mut backend = Backend {
        inner: RollingMockBackend {
            calendar: calendar.clone(),
            eval_config_hash: String::new(),
            supply_calls: vec![],
            evaluated_ids: vec![],
        },
        changed_end: None,
        comparisons: vec![],
    };
    // First attempt interrupts right after primary scan completes (before Backfill starts)
    // to verify checkpoint save + restore across primary -> Backfill transition.
    let mut paused = false;
    let first = store.execute_study_factor_set_build_with_backend(
        task,
        &mut backend,
        None,
        &mut |_, done, total| {
            if !paused && total > 0 && done == total {
                paused = true;
                return Err(FactorServiceError::Interrupted(
                    "pause before backfill".into(),
                ));
            }
            Ok(())
        },
    );
    assert!(matches!(first, Err(FactorServiceError::Interrupted(_))));
    assert!(paused);

    // Second attempt resumes from persisted checkpoint, runs Backfill (hitting cap=4 before f_flow2),
    // and completes bit-exact.
    let detail = store
        .execute_study_factor_set_build_with_backend(
            task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();

    // f_o1 pre-included (ohlcv=1 hits max=1 -> f_o2, f_o3 rejected by upper);
    // rem=3, deficit=intraday(1)+fundamental(2)=3 -> min-reserved!
    // f_flow & f_flow2 deferred, f_id & f_fund admitted, then Backfill admits f_flow and stops at cap=4.
    // get_study_factor_set returns items sorted by spec.sort_by (fitness desc): [f_o1, f_flow, f_id, f_fund].
    assert_eq!(detail.factor_ids, vec![f_o1, f_flow, f_id, f_fund]);
    assert!(!detail.factor_ids.contains(&f_flow2));
    assert!(!detail.factor_ids.contains(&f_o2));
    assert_eq!(
        detail.quota_shortfalls,
        vec![FieldGroupQuotaShortfall {
            field_group: FieldGroup::Fundamental,
            required_min: 2,
            actual_count: 1,
        }]
    );
    assert_eq!(detail.field_group_counts.get(&FieldGroup::Ohlcv), Some(&1));
    assert_eq!(
        detail.field_group_counts.get(&FieldGroup::Intraday),
        Some(&1)
    );
    assert_eq!(
        detail.field_group_counts.get(&FieldGroup::Fundamental),
        Some(&1)
    );
    assert_eq!(
        detail.field_group_counts.get(&FieldGroup::FlowMargin),
        Some(&1)
    );

    // Also test PIT without max_abs_rank_corr with field_group_quotas.
    let pit_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "pit-quotas".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: FactorSetFilterSpec {
                    eval_start: Some(calendar[0]),
                    eval_end: Some(calendar[25]),
                    exact_orthogonal: true,
                    max_factors: Some(3),
                    sort_by: FactorSetPriority::Fitness,
                    field_group_quotas: quotas,
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let pit_task = pit_created.task_id.unwrap();
    let pit_cursor = serde_json::json!({
        "set_id": pit_created.set.id, "segment": 1,
        "spec": serde_json::to_string(&pit_created.set.spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 2, NOW)?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                pit_task,
                claimed.run_epoch,
                MANIFEST,
                &pit_cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();
    let pit_detail = store
        .execute_study_factor_set_build_with_backend(
            pit_task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(pit_detail.factor_ids.len(), 3);
    assert!(pit_detail.factor_ids.contains(&f_id));
    assert!(pit_detail.factor_ids.contains(&f_fund));
    assert_eq!(pit_detail.quota_shortfalls.len(), 1);
}

#[test]
fn exact_orthogonal_with_quotas_and_include_ids_deduplicates_correlated_pair() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let calendar: Vec<TradeDate> = (0..40)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "orth-include-dedup",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: calendar[0].to_string(),
                end_date: Some(calendar[36].to_string()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    let f1 = add_factor(&store, "close / open - 1.0", "2024-01-10");
    let f2 = add_factor(&store, "(close / open - 1.0) * 1.001", "2024-01-10");
    for (fid, fitness) in [(f1, 5.0), (f2, 4.0)] {
        store
            .attach_factor_to_study(study.id, fid, StudyFactorOrigin::Manual)
            .unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'h_inc','cn_a','1d',0.0,'2024-02-06','2024-01-01','2024-02-06',30,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,2.0,?2,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z')",
                    rusqlite::params![fid, fitness],
                )?;
                let eval_id = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                    rusqlite::params![study.id, fid, eval_id],
                )?;
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                    rusqlite::params![study.id, fid],
                )?;
                Ok(())
            })
            .unwrap();
    }

    // Backend marks (f1, f2) as 100% correlated (corr = 1.0 > 0.7).
    struct PairConflictBackend {
        inner: RollingMockBackend,
        pair: (i64, i64),
    }
    impl KernelBackend for PairConflictBackend {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            if let ComputeRequest::PrepareSeedEval(p) = &req {
                self.inner.eval_config_hash = p.segment_end.unwrap().to_string();
            }
            if let ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { queries, targets },
                ..
            }) = req
            {
                let mut pairs = Vec::new();
                for (i, &(left_id, _)) in queries.iter().enumerate() {
                    let row = if targets.is_empty() {
                        &queries[i..]
                    } else {
                        &targets
                    };
                    for &(right_id, _) in row {
                        let conflict = left_id == right_id
                            || (left_id == self.pair.0 && right_id == self.pair.1)
                            || (left_id == self.pair.1 && right_id == self.pair.0);
                        pairs.push(SignedCorrPair {
                            left_id,
                            right_id,
                            mean_rank_corr: Some(if conflict { 1.0 } else { 0.0 }),
                            overlap_days: 22,
                        });
                    }
                }
                return Ok(ComputeResponse::EvalGru(Box::new(
                    EvalGruResponse::CorrPairs(pairs),
                )));
            }
            let mut resp = self.inner.execute_request(req, stop)?;
            if let ComputeResponse::SeedsEvaluated(out) = &mut resp {
                for item in &mut out.items {
                    item.report.as_mut().unwrap().portfolio.fitness =
                        Some(if item.factor_id == self.pair.0 {
                            5.0
                        } else {
                            4.0
                        });
                }
            }
            Ok(resp)
        }
    }

    let mut quotas = BTreeMap::new();
    quotas.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(2),
            ..Default::default()
        },
    );
    let mut backend = PairConflictBackend {
        inner: RollingMockBackend {
            calendar: calendar.clone(),
            eval_config_hash: String::new(),
            supply_calls: vec![],
            evaluated_ids: vec![],
        },
        pair: (f1, f2),
    };

    for (idx, (name, eval_start, eval_end)) in [
        ("static-inc-quota-dedup", None, None),
        ("pit-inc-quota-dedup", Some(calendar[0]), Some(calendar[25])),
    ]
    .into_iter()
    .enumerate()
    {
        let created = store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: name.into(),
                    description: None,
                    tags: vec![],
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    factor_ids: None,
                    spec: FactorSetFilterSpec {
                        eval_start,
                        eval_end,
                        exact_orthogonal: true,
                        max_abs_rank_corr: Some(0.7),
                        max_factors: Some(2),
                        sort_by: FactorSetPriority::Fitness,
                        include_ids: vec![f1, f2],
                        field_group_quotas: quotas.clone(),
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        let task = created.task_id.unwrap();
        let cursor = serde_json::json!({
            "set_id": created.set.id, "segment": 1,
            "spec": serde_json::to_string(&created.set.spec).unwrap(),
        });
        store
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, (idx + 1) as u32, NOW)?.unwrap();
                TaskStore::bind_task_snapshot_in(
                    tx,
                    task,
                    claimed.run_epoch,
                    MANIFEST,
                    &cursor.to_string(),
                    NOW,
                )?;
                Ok(())
            })
            .unwrap();
        let detail = store
            .execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(detail.factor_ids, vec![f1], "case={name}");
        assert_eq!(detail.items.len(), 1, "case={name}");
        assert_eq!(detail.items[0].folded_count, 1, "case={name}");
    }
}

#[test]
fn non_exact_orthogonal_static_and_pit_enforce_field_group_quotas_and_shortfalls() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let calendar: Vec<TradeDate> = (0..40)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "non-exact-quotas",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: calendar[0].to_string(),
                end_date: Some(calendar[36].to_string()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    let f_low = add_factor(&store, "low", "2024-01-10");
    let f_close = add_factor(&store, "close", "2024-01-10");
    for (fid, fitness) in [(f_low, 5.0), (f_close, 4.0)] {
        store
            .attach_factor_to_study(study.id, fid, StudyFactorOrigin::Manual)
            .unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'h_non_ex','cn_a','1d',0.0,'2024-02-06','2024-01-01','2024-02-06',30,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,2.0,?2,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z')",
                    rusqlite::params![fid, fitness],
                )?;
                let eval_id = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                    rusqlite::params![study.id, fid, eval_id],
                )?;
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                    rusqlite::params![study.id, fid],
                )?;
                Ok(())
            })
            .unwrap();
    }

    struct NonExactBackend {
        inner: RollingMockBackend,
        first_id: i64,
    }
    impl KernelBackend for NonExactBackend {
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
                ComputeRequest::CurateScreen(batch) => Ok(ComputeResponse::CurationScreened(
                    CurateScreenOutput::Screened {
                        comparisons: batch.candidates.len() as u64,
                        matches: vec![Vec::new(); batch.candidates.len()],
                    },
                )),
                ComputeRequest::ExactDedup(_) => {
                    Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                        historical_conflicts_by_pos: BTreeMap::new(),
                        intra_round_corrs: Vec::new(),
                        replacement_portfolios: BTreeMap::new(),
                        perf: DataEnginePerf::default(),
                        dedup: DedupWorkerPerf::default(),
                    }))
                }
                other => {
                    let mut resp = self.inner.execute_request(other, stop)?;
                    if let ComputeResponse::SeedsEvaluated(out) = &mut resp {
                        for item in &mut out.items {
                            item.report.as_mut().unwrap().portfolio.fitness =
                                Some(if item.factor_id == self.first_id {
                                    5.0
                                } else {
                                    4.0
                                });
                        }
                    }
                    Ok(resp)
                }
            }
        }
    }

    let mut quotas = BTreeMap::new();
    quotas.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(1),
            ..Default::default()
        },
    );
    quotas.insert(
        FieldGroup::Intraday,
        FieldGroupQuota {
            min: Some(1),
            ..Default::default()
        },
    );
    let mut backend = NonExactBackend {
        inner: RollingMockBackend {
            calendar: calendar.clone(),
            eval_config_hash: String::new(),
            supply_calls: vec![],
            evaluated_ids: vec![],
        },
        first_id: f_low,
    };

    for (idx, (name, eval_start, eval_end)) in [
        ("static-non-exact-quotas", None, None),
        (
            "pit-non-exact-quotas",
            Some(calendar[0]),
            Some(calendar[25]),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let created = store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: name.into(),
                    description: None,
                    tags: vec![],
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    factor_ids: None,
                    spec: FactorSetFilterSpec {
                        eval_start,
                        eval_end,
                        exact_orthogonal: false,
                        max_abs_rank_corr: Some(0.99),
                        max_factors: Some(2),
                        sort_by: FactorSetPriority::Fitness,
                        field_group_quotas: quotas.clone(),
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        let task = created.task_id.unwrap();
        let cursor = serde_json::json!({
            "set_id": created.set.id, "segment": 1,
            "spec": serde_json::to_string(&created.set.spec).unwrap(),
        });
        store
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, (idx + 1) as u32, NOW)?.unwrap();
                TaskStore::bind_task_snapshot_in(
                    tx,
                    task,
                    claimed.run_epoch,
                    MANIFEST,
                    &cursor.to_string(),
                    NOW,
                )?;
                Ok(())
            })
            .unwrap();
        let detail = store
            .execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(detail.factor_ids, vec![f_low], "case={name}");
        assert_eq!(
            detail.field_group_counts.get(&FieldGroup::Ohlcv),
            Some(&1),
            "case={name}"
        );
        assert_eq!(
            detail.quota_shortfalls,
            vec![FieldGroupQuotaShortfall {
                field_group: FieldGroup::Intraday,
                required_min: 1,
                actual_count: 0,
            }],
            "case={name}"
        );
    }

    // Also verify non-derived source_kind=manual omitting factor_ids in PIT mode runs the build
    // task, enforces quotas, and persists shortfalls; and verify exact_orthogonal=true with no
    // corr threshold + loose quota preserves pure ranking even when include_ids names a lower rank.
    let manual_pit = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "manual-pit-quotas".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                factor_ids: None,
                spec: FactorSetFilterSpec {
                    eval_start: Some(calendar[0]),
                    eval_end: Some(calendar[25]),
                    exact_orthogonal: false,
                    max_abs_rank_corr: None,
                    max_factors: Some(2),
                    sort_by: FactorSetPriority::Fitness,
                    field_group_quotas: quotas,
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let manual_task = manual_pit.task_id.unwrap();
    let manual_cursor = serde_json::json!({
        "set_id": manual_pit.set.id, "segment": 1,
        "spec": serde_json::to_string(&manual_pit.set.spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 3, NOW)?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                manual_task,
                claimed.run_epoch,
                MANIFEST,
                &manual_cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();
    let manual_detail = store
        .execute_study_factor_set_build_with_backend(
            manual_task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(manual_detail.factor_ids, vec![f_low]);
    assert_eq!(
        manual_detail.quota_shortfalls,
        vec![FieldGroupQuotaShortfall {
            field_group: FieldGroup::Intraday,
            required_min: 1,
            actual_count: 0,
        }]
    );

    // PIT exact_orthogonal=true, max_abs_rank_corr=None, max_factors=1, include_ids=[f_close]:
    // loose quota ohlcv.max=2 must keep [f_low] (identical to no-quota ranking).
    let mut loose_quota = BTreeMap::new();
    loose_quota.insert(
        FieldGroup::Ohlcv,
        FieldGroupQuota {
            max: Some(2),
            ..Default::default()
        },
    );
    for (offset, (name, q)) in [
        ("pit-exact-no-corr-no-quota", BTreeMap::new()),
        ("pit-exact-no-corr-loose-quota", loose_quota),
    ]
    .into_iter()
    .enumerate()
    {
        let created = store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: name.into(),
                    description: None,
                    tags: vec![],
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    factor_ids: None,
                    spec: FactorSetFilterSpec {
                        eval_start: Some(calendar[0]),
                        eval_end: Some(calendar[25]),
                        exact_orthogonal: true,
                        max_abs_rank_corr: None,
                        max_factors: Some(1),
                        sort_by: FactorSetPriority::Fitness,
                        include_ids: vec![f_close],
                        field_group_quotas: q,
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        let task = created.task_id.unwrap();
        let cursor = serde_json::json!({
            "set_id": created.set.id, "segment": 1,
            "spec": serde_json::to_string(&created.set.spec).unwrap(),
        });
        store
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, (offset + 4) as u32, NOW)?.unwrap();
                TaskStore::bind_task_snapshot_in(
                    tx,
                    task,
                    claimed.run_epoch,
                    MANIFEST,
                    &cursor.to_string(),
                    NOW,
                )?;
                Ok(())
            })
            .unwrap();
        let detail = store
            .execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |_, _, _| Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(detail.factor_ids, vec![f_low], "case={name}");
        assert!(detail.quota_shortfalls.is_empty(), "case={name}");
    }
}
