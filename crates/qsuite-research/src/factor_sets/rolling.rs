use super::*;
use qsuite_worker_proto::observe;
use rolling_eval::WindowEvaluation;
use rolling_select::{Selection, SelectionStep, changes};
use serde_json::json;
use std::time::Duration;

pub(super) struct BuildTask {
    pub id: i64,
    pub epoch: i64,
    pub commit_seq: i64,
    pub saved: Option<RollingBuildProgress>,
}

struct Progress<'a> {
    scope: observe::Scope,
    store: &'a FactorService,
    task: Option<BuildTask>,
    state: RollingBuildProgress,
    total: usize,
    last_display: Option<Instant>,
    notify: &'a mut dyn FnMut(&str, usize, usize) -> Result<()>,
}

impl Progress<'_> {
    fn current(&mut self) -> Result<&mut RollingWindow> {
        self.state
            .current
            .as_mut()
            .ok_or_else(|| invalid("missing active rolling window"))
    }

    fn save(&mut self, message: &str, commit: bool) -> Result<()> {
        let done = self.state.completed.len();
        if let Some(task) = &mut self.task {
            let seq = commit.then_some(task.commit_seq + 1);
            let stage = if message.is_empty() {
                ROLLING_STAGE.to_owned()
            } else {
                format!("第 {}/{} 片 · {message}", done + 1, self.total)
            };
            let start = commit.then(observe::now).flatten();
            let result = self.store.record_rolling_progress(
                task.id,
                task.epoch,
                seq,
                self.total,
                &stage,
                &self.state,
            );
            if let Some(start) = start {
                let phase = if self.state.current.is_none() {
                    "window"
                } else if self.state.position.is_some() {
                    "wave"
                } else {
                    "candidates"
                };
                observe::event("checkpoint", || {
                    json!({"scope":self.scope,"start_us":start,"commit_seq":seq,"phase":phase,
                    "completed":done,"status":match &result{Ok(true)=>"committed",Ok(false)=>"stale",Err(_)=>"error"}})
                });
            }
            if !result? {
                return Err(FactorServiceError::Interrupted(
                    "rolling factor set build stopped".into(),
                ));
            }
            if let Some(seq) = seq {
                task.commit_seq = seq;
            }
        }
        (self.notify)(ROLLING_STAGE, done, self.total)
    }

    fn complete_window(
        &mut self,
        selected: Vec<i64>,
        quota_shortfalls: Vec<FieldGroupQuotaShortfall>,
    ) -> Result<()> {
        let mut done = self
            .state
            .current
            .take()
            .ok_or_else(|| invalid("missing completed rolling window"))?;
        done.selected = selected;
        done.quota_shortfalls = quota_shortfalls;
        self.state.completed.push(done);
        self.state.position = None;
        self.save("", true)
    }

    fn evaluation(&mut self, label: &str, done: usize, total: usize) -> Result<()> {
        // Only waits and actual batches reach this callback. A fill may now
        // follow a committed wave. Update the display without moving its cursor.
        if done > 0
            && done < total
            && self
                .last_display
                .is_some_and(|t| t.elapsed() < Duration::from_secs(1))
        {
            return Ok(());
        }
        // A waiting task has no dispatched work to count.
        if total == 0 {
            return self.save(label, false);
        }
        // Always show the start of a new batch, even if its cached prefix is nonzero.
        self.last_display = (done < total).then(Instant::now);
        self.save(&format!("{label} {done}/{total} 个因子"), false)
    }

    fn wave(&mut self, cursor: &RollingPosition, ids: &[i64], count: usize) -> Result<()> {
        self.state.position = Some(cursor.clone());
        self.current()?.selected = ids.to_vec();
        let phase = match cursor.phase {
            RollingPhase::Retain => "在位留存",
            RollingPhase::Fill => "按排名补位",
            RollingPhase::Backfill => "配额兜底回填",
        };
        self.save(
            &format!(
                "{phase} {}/{count} · 已选 {} 个因子",
                cursor.next,
                ids.len()
            ),
            true,
        )
    }
}

fn candidate_digest(candidates: &[FactorSetBuildCandidate]) -> String {
    let mut hash = Sha256::new();
    for c in candidates {
        hash.update(c.factor_id.to_le_bytes());
        hash.update((c.expr_toml.len() as u64).to_le_bytes());
        hash.update(c.expr_toml.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

fn same_candidates(
    compiled: &[Candidate],
    candidates: &[FactorSetBuildCandidate],
    stop: Option<&AtomicBool>,
) -> Result<bool> {
    if compiled.len() != candidates.len() {
        return Ok(false);
    }
    for (cached, input) in compiled.iter().zip(candidates) {
        check_stop(stop)?;
        if cached.id != input.factor_id || cached.expr != input.expr_toml {
            return Ok(false);
        }
    }
    Ok(true)
}

// The explicit includes are fixed for the lifetime of this plan. A skipped
// legacy expression leaves a shorter compiled list, so it cannot mask an edit.
fn refresh_compiled(
    compiled: &mut Vec<Candidate>,
    candidates: &[FactorSetBuildCandidate],
    spec: &FactorSetFilterSpec,
    stop: Option<&AtomicBool>,
) -> Result<bool> {
    let reuse = same_candidates(compiled, candidates, stop)?;
    if !reuse {
        // Release the previous window before allocating its replacement.
        *compiled = Vec::new();
        let includes = spec
            .include_ids
            .iter()
            .filter(|id| !spec.exclude_ids.contains(id))
            .copied()
            .collect();
        *compiled = compile_candidates_skipping_legacy(candidates, &includes, stop)?;
    }
    Ok(reuse)
}

#[test]
fn compilation_reuse_requires_matching_ordered_inputs_and_honors_stop() {
    let spec = FactorSetFilterSpec {
        include_ids: vec![1],
        ..Default::default()
    };
    let stop = AtomicBool::new(false);
    let refresh = |cache: &mut Vec<Candidate>, inputs: &[FactorSetBuildCandidate]| {
        refresh_compiled(cache, inputs, &spec, Some(&stop))
    };
    let mut inputs = [
        FactorSetBuildCandidate {
            factor_id: 1,
            expr_toml: "[steps]\noutput = 'close'".into(),
            field_groups: vec![FieldGroup::Ohlcv],
        },
        FactorSetBuildCandidate {
            factor_id: 2,
            expr_toml: "[steps]\noutput = 'open'".into(),
            field_groups: vec![FieldGroup::Ohlcv],
        },
    ];
    let mut cache = Vec::new();
    assert!(!refresh(&mut cache, &inputs).unwrap());
    assert!(refresh(&mut cache, &inputs).unwrap());
    stop.store(true, Ordering::Release);
    assert!(matches!(
        refresh(&mut cache, &inputs),
        Err(FactorServiceError::Interrupted(_))
    ));
    stop.store(false, Ordering::Release);
    inputs[1].expr_toml.push(' ');
    assert!(!refresh(&mut cache, &inputs).unwrap());
    assert_eq!(cache[1].expr, inputs[1].expr_toml);
    inputs[1].factor_id = 3;
    assert!(!refresh(&mut cache, &inputs).unwrap());
    assert_eq!(cache[1].id, 3);
    inputs.swap(0, 1);
    assert!(!refresh(&mut cache, &inputs).unwrap());
    assert_eq!(cache[0].id, 3);
    inputs[0].expr_toml = "invalid".into();
    assert!(!refresh(&mut cache, &inputs).unwrap());
    assert_eq!(cache.len(), 1);
    assert!(!refresh(&mut cache, &inputs).unwrap());
    inputs[1].expr_toml = "invalid".into();
    assert!(matches!(
        refresh(&mut cache, &inputs),
        Err(FactorServiceError::Factor(_))
    ));
    assert!(cache.is_empty());
}

type Window = (usize, TradeDate, TradeDate, TradeDate);

struct Plan<'a> {
    store: &'a FactorService,
    study: &'a StudyRecord,
    spec: &'a FactorSetFilterSpec,
    rolling: &'a FactorSetRollingSpec,
    frozen: Option<&'a CombineRollingPlan>,
    stop: Option<&'a AtomicBool>,
    compiled: Vec<Candidate>,
    ppy: Option<f64>,
    custom_head: Option<qsuite_factor_types::eval::HeadEvalSpec>,
}

impl Plan<'_> {
    fn prepare(
        &self,
        backend: &mut dyn KernelBackend,
        start: TradeDate,
        end: Option<TradeDate>,
    ) -> Result<PrepareSeedEvalOutput> {
        prepare_seed_eval_with_overrides(
            self.study,
            start,
            end,
            Some(self.spec),
            self.custom_head,
            self.ppy,
            backend,
            self.stop,
        )
    }

    fn prefetch(
        &self,
        backend: &mut dyn KernelBackend,
        start: TradeDate,
        scope: RollingSliceScope<'_>,
        ann: f64,
        stop: &AtomicBool,
    ) -> Result<()> {
        check_stop(Some(stop))?;
        let candidates = self
            .store
            .rolling_candidates_for_plan(&scope, self.spec, self.frozen)?;
        if candidates.is_empty() {
            return Ok(());
        }
        let prepared = prepare_seed_eval_with_overrides(
            self.study,
            start,
            Some(scope.window_end),
            Some(self.spec),
            self.custom_head,
            self.ppy,
            backend,
            Some(stop),
        )?;
        let mut changed = Vec::new();
        let compiled = if same_candidates(&self.compiled, &candidates, Some(stop))? {
            &self.compiled
        } else {
            refresh_compiled(&mut changed, &candidates, self.spec, Some(stop))?;
            &changed
        };
        WindowEvaluation {
            store: self.store,
            prepared: &prepared,
            spec: self.spec,
            compiled,
            input_digest: &candidate_digest(&candidates),
            ann,
            stop: Some(stop),
        }
        .prefetch(backend)
    }

    fn with_next(
        &self,
        backend: &mut dyn KernelBackend,
        parent: observe::Scope,
        next: Option<(TradeDate, RollingSliceScope<'_>)>,
        ann: f64,
        foreground: impl FnOnce(&mut dyn KernelBackend) -> Result<()>,
    ) -> Result<()> {
        if let Some((start, scope)) = next {
            let target = observe::Scope {
                window: parent.window.and_then(|w| w.checked_add(1)),
                prefetch: true,
                ..parent
            };
            target.mark("prefetch_plan");
            let mut foreground = Some(foreground);
            let mut result = None;
            backend.with_prefetch(
                self.stop.unwrap_or(&AtomicBool::new(false)),
                &mut |backend| {
                    let Some(run) = foreground.take() else {
                        return false;
                    };
                    let outcome = run(backend);
                    let ok = outcome.is_ok();
                    result = Some(outcome);
                    ok
                },
                &mut |backend, stop| {
                    backend.set_observation(target);
                    let mut span = target.span("prefetch");
                    let result = self.prefetch(backend, start, scope, ann, stop);
                    span.status = match &result {
                        Ok(()) => "returned",
                        Err(FactorServiceError::Interrupted(_)) => "cancelled",
                        Err(_) if stop.load(std::sync::atomic::Ordering::Acquire) => "cancelled",
                        Err(_) => "error",
                    };
                    if let Err(error) = result {
                        tracing::debug!(%error, window_end = %scope.window_end,
                            "rolling prefetch stopped; foreground will recheck the cache");
                    }
                },
            );
            result.ok_or_else(|| invalid("missing foreground rolling selection"))?
        } else {
            parent.mark("prefetch_disabled");
            foreground(backend)
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the independent next window has no selection or checkpoint state"
    )]
    fn run_window(
        &mut self,
        backend: &mut dyn KernelBackend,
        prepared: &PrepareSeedEvalOutput,
        candidates: &[FactorSetBuildCandidate],
        previous: &[i64],
        required: &HashSet<i64>,
        progress: &mut Progress<'_>,
        next: Option<(TradeDate, RollingSliceScope<'_>)>,
    ) -> Result<()> {
        let compilation_reused =
            refresh_compiled(&mut self.compiled, candidates, self.spec, self.stop)?;
        let compiled = &self.compiled;
        let ann = qsuite_factor_types::eval::annualization_periods(
            self.study
                .market_domain()
                .map_err(FactorServiceError::Storage)?,
            self.study
                .bar_interval_typed()
                .map_err(FactorServiceError::Storage)?,
        );
        let input_digest = progress.current()?.input_digest.clone();
        let evaluation = WindowEvaluation {
            store: self.store,
            prepared,
            spec: self.spec,
            compiled,
            input_digest: &input_digest,
            ann,
            stop: self.stop,
        };
        let started = Instant::now();
        let parent = progress.scope;
        let probe = evaluation.probe(required, previous, |stage, done, total| {
            progress.evaluation(stage, done, total)
        })?;
        let needs_compute = probe.needs_compute() || self.spec.uses_cne5();
        let rank = |backend: &mut dyn KernelBackend, progress: &mut Progress<'_>| -> Result<_> {
            let mut ranking = evaluation.finish(backend, probe, |stage, done, total| {
                progress.evaluation(stage, done, total)
            })?;
            let stats = &mut ranking.stats;
            stats.evaluation_and_ranking =
                started.elapsed().saturating_sub(stats.read + stats.write);
            Ok(ranking)
        };
        let select = |backend: &mut dyn KernelBackend,
                      progress: &mut Progress<'_>,
                      mut ranking: rolling_eval::Ranking<'_>| {
            let mut correlations =
                rolling_corr::WindowCorrelations::new(self.store, prepared, compiled);
            let position = progress.state.position.clone();
            let saved_ids = progress.current()?.selected.clone();
            let mut resume = position.as_ref().map(|p| (p, saved_ids.as_slice()));
            let mut continuation = None;
            let mut correlation = Duration::ZERO;
            let mut waves = 0;
            let wave_index = std::cell::Cell::new(0usize);
            let kept_checked = std::cell::Cell::new(false);
            let peer_checked = std::cell::Cell::new(false);
            let mut foreground = parent.span("foreground");
            let (selected, shortfalls) = loop {
                let ranked = &ranking.items;
                if progress.state.position.is_none() {
                    progress.save(&format!("筛选 {} 个候选", ranked.len()), false)?;
                }
                let selection = Selection {
                    spec: self.spec,
                    rolling: self.rolling,
                    ann,
                    study_fee_bps: self.study.fee_bps,
                    previous,
                    ranked,
                };
                let step = selection.select_prefix(
                    ranking.partial_end,
                    resume.take(),
                    continuation.take(),
                    |wave, kept, limit| {
                        let started = Instant::now();
                        backend.set_observation(observe::Scope {
                            wave: Some(wave_index.get()),
                            comparison: Some(if kept.is_empty() { "peer" } else { "kept" }),
                            ..parent
                        });
                        let result = correlations.compare(backend, wave, kept, limit, self.stop)?;
                        if kept.is_empty() {
                            peer_checked.set(true);
                        } else {
                            kept_checked.set(true);
                        }
                        correlation += started.elapsed();
                        Ok(result)
                    },
                    |cursor, ids| {
                        check_stop(self.stop)?;
                        waves += usize::from(self.spec.max_abs_rank_corr.is_some());
                        progress.scope.wave = Some(wave_index.get());
                        let kept = kept_checked.replace(false);
                        let peer = peer_checked.replace(false);
                        observe::event("wave_decided", || {
                            json!({
                                "scope": progress.scope, "kept_checked": kept,
                                "peer_checked": peer, "selected": ids.len()
                            })
                        });
                        wave_index.set(wave_index.get().saturating_add(1));
                        progress.wave(cursor, ids, ranked.len())
                    },
                )?;
                progress.scope = parent;
                backend.set_observation(parent);
                match step {
                    SelectionStep::Complete(ids, shortfalls) => break (ids, shortfalls),
                    SelectionStep::Extend(next) => {
                        continuation = Some(next);
                        evaluation.extend(backend, &mut ranking, |stage, done, total| {
                            progress.evaluation(stage, done, total)
                        })?;
                    }
                }
            };
            ranking.record(backend, compiled.len());
            let stats = &ranking.stats;
            let count = selected.len();
            if self.spec.uses_cne5() {
                let ids: HashSet<_> = selected.iter().copied().collect();
                let members = ranking.items.iter().filter(|i| ids.contains(&i.factor_id));
                progress.current()?.cne5 = Some(ranking.cne5.selection(self.spec, members));
            }
            // Persist the ordered boundary as soon as selection finishes,
            // even if the independent fill for the next window is still running.
            progress.complete_window(selected, shortfalls)?;
            foreground.status = "completed";
            drop(foreground);
            tracing::info!(
                task_id = ?progress.task.as_ref().map(|t| t.id),
                study_id = self.study.id,
                window_end = %prepared.resolved_end,
                candidates = compiled.len(),
                compilation_reused,
                screened = stats.screened,
                evaluated = stats.evaluated,
                qualified = ranking.items.len(),
                deferred = ranking.deferred(),
                selected = count,
                waves,
                correlation_hits = correlations.hits,
                correlation_pairs = correlations.computed,
                correlation_blocks = correlations.blocks,
                evaluation_and_ranking_ms = stats.evaluation_and_ranking.as_millis(),
                same_window_wait_ms = stats.wait.as_millis(),
                cache_read_ms = stats.read.as_millis(),
                cache_write_ms = stats.write.as_millis(),
                correlation_ms = correlation.as_millis(),
                "rolling factor selection completed"
            );
            Ok(())
        };

        // A warm reader only has useful work to overlap when it ranks enough
        // candidates for a correlation pass. A cold owner starts both streams now.
        if needs_compute {
            self.with_next(backend, parent, next, ann, |backend| {
                let ready = rank(backend, progress)?;
                select(backend, progress, ready)
            })
        } else {
            let ready = rank(backend, progress)?;
            let next =
                next.filter(|_| self.spec.max_abs_rank_corr.is_some() && ready.items.len() > 1);
            self.with_next(backend, parent, next, ann, |backend| {
                select(backend, progress, ready)
            })
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "initial task and continuation share the same rolling window plan"
)]
pub(super) fn build_rolling_slices_with_backend(
    store: &FactorService,
    study: &StudyRecord,
    set_id: i64,
    segment_seq: i32,
    spec: &FactorSetFilterSpec,
    rolling: &FactorSetRollingSpec,
    frozen: Option<&CombineRollingPlan>,
    prev_slices: &[FactorSetSliceRecord],
    mut task: Option<BuildTask>,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
    progress: &mut dyn FnMut(&str, usize, usize) -> Result<()>,
) -> Result<(Vec<FactorSetSliceRecord>, Option<String>)> {
    let seg = study
        .segment(segment_seq)
        .ok_or_else(|| invalid("missing segment for rolling factor set"))?;
    let seg_start: TradeDate = parse_stored(seg.start_date.clone())?;
    let mut plan = Plan {
        store,
        study,
        spec,
        rolling,
        frozen,
        stop,
        compiled: Vec::new(),
        ppy: (study.market != "cn_a").then(|| {
            let m = study
                .market_domain()
                .unwrap_or(qsuite_core::MarketDomain::CnA);
            let iv = study
                .bar_interval_typed()
                .unwrap_or(qsuite_core::BarInterval::D1);
            qsuite_factor_types::eval::annualization_periods(m, iv)
        }),
        custom_head: Some(qsuite_factor_types::eval::HeadEvalSpec {
            horizon: rolling.eval_horizon,
            head_quantile: rolling.head_quantile,
        }),
    };
    // The segment calendar can include gaps between observation windows and
    // dates after the last rebalance. Check constituent history in the actual
    // windows below. The checkpoint digest also includes the full set spec.
    let calendar = prepare_seed_eval_with_overrides(
        study,
        seg_start,
        seg.end_date.clone().map(parse_stored).transpose()?,
        Some(&FactorSetFilterSpec {
            neutralize: spec.neutralize,
            ..Default::default()
        }),
        plan.custom_head,
        plan.ppy,
        backend,
        stop,
    )?;
    let dates = calendar
        .calendar_dates
        .iter()
        .map(|s| parse_stored(s.clone()))
        .collect::<Result<Vec<_>>>()?;
    let schedule = compute_rolling_slice_schedule(
        &dates,
        seg_start,
        calendar.resolved_end,
        rolling,
        prev_slices,
    )?;
    let total = schedule.len();
    let mut digest = Sha256::new();
    digest.update(serde_json::to_vec(&(
        "rolling_v3",
        study.id,
        set_id,
        segment_seq,
        spec,
        &calendar.eval_config_hash,
        &calendar.calendar_dates,
    ))?);
    let plan_digest = format!("{:x}", digest.finalize());
    let state = task
        .as_mut()
        .and_then(|t| t.saved.take())
        .filter(|s| s.plan_digest == plan_digest)
        .unwrap_or_else(|| RollingBuildProgress {
            plan_digest,
            completed: Vec::new(),
            current: None,
            position: None,
        });
    if state.completed.len() + usize::from(state.current.is_some()) > total
        || (state.position.is_some() && state.current.is_none())
    {
        return Err(invalid("rolling checkpoint outside window plan"));
    }
    let previous_scope = backend.observation();
    let trace = observe::Scope {
        set_id: Some(set_id),
        segment: Some(segment_seq),
        h: Some(rolling.eval_horizon),
        ..task
            .as_ref()
            .map(|t| observe::Scope::task(t.id, t.epoch))
            .unwrap_or(previous_scope)
    };
    let mut tracker = Progress {
        scope: trace,
        store,
        task,
        state,
        total,
        last_display: None,
        notify: progress,
    };
    let holdout = study
        .segments
        .iter()
        .find(|s| s.seq > 1 && s.unlocked_at.is_some())
        .and_then(|s| s.unlocked_at.as_deref());
    let build_segment_seq = prev_slices.first().map_or(segment_seq, |s| s.segment_seq);
    let mut built: Vec<FactorSetSliceRecord> = Vec::with_capacity(total);
    let mut previous = prev_slices
        .last()
        .map_or_else(Vec::new, |r| r.factor_ids.clone());
    let mut last_hash = None;
    let scope = |window_end| RollingSliceScope {
        study_id: study.id,
        segment_seq,
        build_segment_seq,
        window_end,
        resolved_segment_end: calendar.resolved_end,
        holdout_unlocked_at: holdout,
    };
    for (idx, window) in schedule.iter().copied().enumerate() {
        check_stop(stop)?;
        tracker.scope = observe::Scope {
            window: Some(idx),
            ..trace
        };
        backend.set_observation(tracker.scope);
        let mut window_span = tracker.scope.span("window");
        tracker.scope.mark("window_enter");
        let (_, start, end, _) = window;
        let mut candidates = store.rolling_candidates_for_plan(&scope(end), spec, frozen)?;
        // A restart must not add newly imported factors to a window already
        // started. Still honor edits to existing expressions and governance.
        let saved = tracker
            .state
            .completed
            .get(idx)
            .or(tracker.state.current.as_ref());
        if let Some(saved) = saved {
            candidates.retain(|c| c.factor_id <= saved.last_candidate_id);
        }
        let input_digest = candidate_digest(&candidates);
        // Recheck the per-window identity, not just the segment-wide calendar.
        // This only resolves the evaluation context, never evaluates a factor.
        let prepared = if candidates.is_empty() {
            None
        } else {
            Some(plan.prepare(backend, start, Some(end))?)
        };
        let hash = prepared.as_ref().map(|p| p.eval_config_hash.clone());
        let same_inputs =
            saved.is_some_and(|s| s.input_digest == input_digest && s.eval_config_hash == hash);
        if same_inputs && let Some(saved) = saved {
            let mut seen = HashSet::with_capacity(saved.selected.len());
            if saved.selected.iter().any(|id| {
                !seen.insert(*id)
                    || candidates
                        .binary_search_by_key(id, |c| c.factor_id)
                        .is_err()
            }) {
                return Err(invalid("invalid rolling checkpoint members"));
            }
            if idx < tracker.state.completed.len()
                && spec.uses_cne5()
                && !saved.selected.is_empty()
                && saved.cne5.as_ref().is_none_or(|diagnosis| {
                    diagnosis.coverage.ret_kind != spec.cne5.effective_ret_kind()
                        || diagnosis.members.len() != saved.selected.len()
                        || saved
                            .selected
                            .iter()
                            .any(|id| !diagnosis.members.contains_key(id))
                })
            {
                return Err(invalid("invalid CNE5 rolling checkpoint"));
            }
        }
        if !same_inputs || idx >= tracker.state.completed.len() {
            if !same_inputs {
                tracker.state.completed.truncate(idx);
                tracker.state.position = None;
                tracker.state.current = Some(RollingWindow {
                    cne5: None,
                    last_candidate_id: candidates.last().map_or(0, |c| c.factor_id),
                    input_digest,
                    eval_config_hash: hash,
                    selected: Vec::new(),
                    quota_shortfalls: Vec::new(),
                });
                tracker.save("准备候选", true)?;
            }
            if let Some(prepared) = prepared {
                let mut required: HashSet<_> = spec.include_ids.iter().copied().collect();
                // Per-slice details show this window's metrics for dropped
                // members, including those that fail the early screen.
                required.extend(previous.iter().copied());
                // The detail view joins every selected member to the final
                // window's report, including members not retained there.
                if idx + 1 == total {
                    required.extend(
                        prev_slices
                            .iter()
                            .chain(&built)
                            .flat_map(|s| s.factor_ids.iter().copied()),
                    );
                }
                plan.run_window(
                    backend,
                    &prepared,
                    &candidates,
                    &previous,
                    &required,
                    &mut tracker,
                    schedule
                        .get(idx + 1)
                        .map(|&(_, start, end, _)| (start, scope(end))),
                )?;
            } else {
                let shortfalls = quota::build_tracker(spec)?.shortfalls();
                tracker.complete_window(Vec::new(), shortfalls)?;
            }
            window_span.status = if candidates.is_empty() {
                "empty"
            } else {
                "completed"
            };
        } else {
            window_span.status = "restored";
        }
        let done = &tracker.state.completed[idx];
        if let Some(hash) = &done.eval_config_hash {
            last_hash = Some(hash.clone());
            if !done.selected.is_empty() {
                built.push(slice_record(
                    set_id,
                    segment_seq,
                    window,
                    hash,
                    &previous,
                    done,
                ));
                previous.clone_from(&done.selected);
            }
        }
    }
    // A retry may inherit a complete prefix from a failed task just before
    // publication. Give the new task its own committed progress as well.
    if total > 0
        && tracker
            .task
            .as_ref()
            .is_some_and(|task| task.commit_seq <= 1)
    {
        tracker.save("", true)?;
    }
    backend.set_observation(previous_scope);
    Ok((built, last_hash))
}

fn slice_record(
    set_id: i64,
    segment_seq: i32,
    window: Window,
    hash: &str,
    previous: &[i64],
    done: &RollingWindow,
) -> FactorSetSliceRecord {
    let (slice_seq, start, end, effective) = window;
    let (replaced_count, jaccard_prev) = changes(previous, &done.selected);
    FactorSetSliceRecord {
        cne5: done.cne5.clone(),
        set_id,
        segment_seq,
        slice_seq,
        window_start: start.to_string(),
        window_end: end.to_string(),
        effective_date: effective.to_string(),
        eval_config_hash: hash.to_owned(),
        factor_ids: done.selected.clone(),
        field_group_counts: BTreeMap::new(),
        quota_shortfalls: done.quota_shortfalls.clone(),
        replaced_count,
        jaccard_prev,
        created_at: String::new(),
    }
}
