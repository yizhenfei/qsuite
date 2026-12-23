use super::*;
use qsuite_storage::tasks::TaskStore;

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
    assert_eq!(build.backend.comparisons.first().unwrap().0, "2024-01-30");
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
