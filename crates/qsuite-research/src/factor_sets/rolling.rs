use super::*;
use rolling_eval::WindowEvaluation;
use rolling_select::{Selection, changes};
use std::time::Duration;

pub(super) struct BuildTask {
    pub id: i64,
    pub epoch: i64,
    pub commit_seq: i64,
    pub saved: Option<RollingBuildProgress>,
}

struct Progress<'a> {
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
            if !self.store.record_rolling_progress(
                task.id,
                task.epoch,
                seq,
                self.total,
                &stage,
                &self.state,
            )? {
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

    fn evaluation(&mut self, label: &str, done: usize, total: usize) -> Result<()> {
        // On recovery, cached evaluation rows are read before continuing the
        // selection pass. Don't replace a later stage with cache-read counters.
        if self.state.position.is_some()
            || (done > 0
                && done < total
                && self
                    .last_display
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(1)))
        {
            return Ok(());
        }
        self.last_display = Some(Instant::now());
        self.save(&format!("{label} {done}/{total} 个因子"), false)
    }

    fn wave(&mut self, cursor: &RollingPosition, ids: &[i64], count: usize) -> Result<()> {
        self.state.position = Some(cursor.clone());
        self.current()?.selected = ids.to_vec();
        let phase = match cursor.phase {
            RollingPhase::Retain => "在位留存",
            RollingPhase::Fill => "按排名补位",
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

type Window = (usize, TradeDate, TradeDate, TradeDate);

struct Plan<'a> {
    store: &'a FactorService,
    study: &'a StudyRecord,
    spec: &'a FactorSetFilterSpec,
    rolling: &'a FactorSetRollingSpec,
    stop: Option<&'a AtomicBool>,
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
            self.spec.neutralize,
            self.custom_head,
            self.ppy,
            backend,
            self.stop,
        )
    }

    fn run_window(
        &self,
        backend: &mut dyn KernelBackend,
        prepared: &PrepareSeedEvalOutput,
        candidates: &[FactorSetBuildCandidate],
        previous: &[i64],
        required: &HashSet<i64>,
        progress: &mut Progress<'_>,
    ) -> Result<Vec<i64>> {
        let includes = self
            .spec
            .include_ids
            .iter()
            .filter(|id| !self.spec.exclude_ids.contains(id))
            .copied()
            .collect();
        let compiled = compile_candidates_skipping_legacy(candidates, &includes, self.stop)?;
        let ann = qsuite_factor_types::eval::annualization_periods(
            self.study
                .market_domain()
                .map_err(FactorServiceError::Storage)?,
            self.study
                .bar_interval_typed()
                .map_err(FactorServiceError::Storage)?,
        );
        let evaluation = WindowEvaluation {
            store: self.store,
            prepared,
            spec: self.spec,
            compiled: &compiled,
            ann,
            stop: self.stop,
        };
        let started = Instant::now();
        let (ranked, stats) =
            evaluation.ranked(backend, required, previous, |stage, done, total| {
                progress.evaluation(stage, done, total)
            })?;
        let evaluation_elapsed = started.elapsed().saturating_sub(stats.read + stats.write);
        let expressions = compiled.iter().map(|c| (c.id, c.expr.as_str())).collect();
        let position = progress.state.position.clone();
        let saved_ids = progress.current()?.selected.clone();
        if position.is_none() {
            progress.save(&format!("筛选 {} 个候选", ranked.len()), false)?;
        }
        let selection = Selection {
            spec: self.spec,
            rolling: self.rolling,
            ann,
            previous,
            ranked: &ranked,
        };
        let mut correlation = Duration::ZERO;
        let mut waves = 0;
        let selected = selection.select(
            position.as_ref().map(|p| (p, saved_ids.as_slice())),
            |wave, kept, limit| {
                let started = Instant::now();
                let result = rolling_corr::compare_wave(
                    backend,
                    prepared,
                    &expressions,
                    wave,
                    kept,
                    limit,
                    self.stop,
                )?;
                correlation += started.elapsed();
                Ok(result)
            },
            |cursor, ids| {
                check_stop(self.stop)?;
                waves += usize::from(self.spec.max_abs_rank_corr.is_some());
                progress.wave(cursor, ids, ranked.len())
            },
        )?;
        tracing::info!(
            task_id = ?progress.task.as_ref().map(|t| t.id),
            study_id = self.study.id,
            window_end = %prepared.resolved_end,
            candidates = compiled.len(),
            screened = stats.screened,
            evaluated = stats.evaluated,
            qualified = ranked.len(),
            selected = selected.len(),
            waves,
            evaluation_and_ranking_ms = evaluation_elapsed.as_millis(),
            cache_read_ms = stats.read.as_millis(),
            cache_write_ms = stats.write.as_millis(),
            correlation_ms = correlation.as_millis(),
            "rolling factor selection completed"
        );
        Ok(selected)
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
    let plan = Plan {
        store,
        study,
        spec,
        rolling,
        stop,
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
    let calendar = plan.prepare(
        backend,
        seg_start,
        seg.end_date.clone().map(parse_stored).transpose()?,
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
        "rolling_v2",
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
    let mut tracker = Progress {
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
    for (idx, window) in schedule.into_iter().enumerate() {
        check_stop(stop)?;
        let (_, start, end, _) = window;
        let mut candidates = store.rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study.id,
                segment_seq,
                build_segment_seq,
                window_end: end,
                resolved_segment_end: calendar.resolved_end,
                holdout_unlocked_at: holdout,
            },
            spec,
        )?;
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
        }
        if !same_inputs || idx >= tracker.state.completed.len() {
            if !same_inputs {
                tracker.state.completed.truncate(idx);
                tracker.state.position = None;
                tracker.state.current = Some(RollingWindow {
                    last_candidate_id: candidates.last().map_or(0, |c| c.factor_id),
                    input_digest,
                    eval_config_hash: hash,
                    selected: Vec::new(),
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
                let ids = plan.run_window(
                    backend,
                    &prepared,
                    &candidates,
                    &previous,
                    &required,
                    &mut tracker,
                )?;
                tracker.current()?.selected = ids;
            }
            let done = tracker
                .state
                .current
                .take()
                .ok_or_else(|| invalid("missing completed rolling window"))?;
            tracker.state.completed.push(done);
            tracker.state.position = None;
            tracker.save("", true)?;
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
                    &done.selected,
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
    Ok((built, last_hash))
}

fn slice_record(
    set_id: i64,
    segment_seq: i32,
    window: Window,
    hash: &str,
    previous: &[i64],
    selected: &[i64],
) -> FactorSetSliceRecord {
    let (slice_seq, start, end, effective) = window;
    let (replaced_count, jaccard_prev) = changes(previous, selected);
    FactorSetSliceRecord {
        set_id,
        segment_seq,
        slice_seq,
        window_start: start.to_string(),
        window_end: end.to_string(),
        effective_date: effective.to_string(),
        eval_config_hash: hash.to_owned(),
        factor_ids: selected.to_vec(),
        replaced_count,
        jaccard_prev,
        created_at: String::new(),
    }
}
