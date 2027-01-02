use super::*;
use rolling_corr::WaveConflicts;

pub(super) fn retain_goal(
    max_factors: Option<usize>,
    max_replacements: Option<usize>,
    prev_len: usize,
) -> usize {
    if prev_len == 0 {
        return 0;
    }
    max_replacements.map_or(0, |max_rep| {
        max_factors.unwrap_or(prev_len).saturating_sub(max_rep)
    })
}

pub(super) fn challenger_candidate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    ann: f64,
    study_fee_bps: f64,
) -> bool {
    passes_factor_set_scalar_for_study(item, spec, ann, study_fee_bps)
        && spec
            .min_positive_year_ratio
            .is_none_or(|min| item.positive_year_ratio.is_some_and(|r| r >= min))
}

pub(super) fn incumbent_candidate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    rolling: &FactorSetRollingSpec,
    ann: f64,
    study_fee_bps: f64,
) -> bool {
    passes_factor_set_incumbent_hygiene(item, spec)
        && net_head_excess(
            item.research.custom_head_ann_excess,
            item.research.custom_head_one_sided_turnover,
            rolling.eval_horizon,
            spec.effective_round_trip_cost_bps(study_fee_bps),
            ann,
        )
        .is_some_and(|v| v > 0.0)
}

pub(super) fn passes_challenger_gate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    ann: f64,
    study_fee_bps: f64,
) -> bool {
    challenger_candidate(item, spec, ann, study_fee_bps)
        && (!spec.uses_cne5()
            || (spec.cne5_sortable(item) && spec.cne5.matches(item.cne5.as_ref(), false)))
}

pub(super) fn passes_incumbent_retain_gate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    rolling: &FactorSetRollingSpec,
    ann: f64,
    study_fee_bps: f64,
) -> bool {
    incumbent_candidate(item, spec, rolling, ann, study_fee_bps)
        && (!spec.uses_cne5()
            || (spec.cne5_sortable(item) && spec.cne5.matches(item.cne5.as_ref(), true)))
}

#[derive(Clone, Copy)]
struct Eligibility {
    retain: bool,
    fill: bool,
}

pub(super) struct Selection<'a> {
    pub spec: &'a FactorSetFilterSpec,
    pub rolling: &'a FactorSetRollingSpec,
    pub ann: f64,
    pub study_fee_bps: f64,
    pub previous: &'a [i64],
    pub ranked: &'a [FactorSetItemSummary],
}

// Only returned at a stable fill boundary in the current window. A persisted
// checkpoint must always go through the full digest check below.
pub(super) struct FillResume {
    next: usize,
    selected: Vec<i64>,
    deferred: Vec<usize>,
}

pub(super) enum SelectionStep {
    Complete(Vec<i64>, Vec<FieldGroupQuotaShortfall>),
    Extend(FillResume),
}

impl Selection<'_> {
    #[cfg(test)]
    pub fn select(
        &self,
        resume: Option<(&RollingPosition, &[i64])>,
        compare: impl FnMut(&[i64], &[i64], f64) -> Result<WaveConflicts>,
        checkpoint: impl FnMut(&RollingPosition, &[i64]) -> Result<()>,
    ) -> Result<(Vec<i64>, Vec<FieldGroupQuotaShortfall>)> {
        match self.select_prefix(None, resume, None, compare, checkpoint)? {
            SelectionStep::Complete(ids, shortfalls) => Ok((ids, shortfalls)),
            SelectionStep::Extend(_) => unreachable!("full ranking has no deferred evaluations"),
        }
    }

    /// Three-stage dual-layer hysteresis + multi-label quota selection:
    /// - Stage A (`Retain`): protect up to `goal = cap.saturating_sub(R)` (or
    ///   `prev.len().saturating_sub(R)` when `max_factors` is unset) incumbents
    ///   satisfying hygiene bounds, `net_head_excess > 0.0`, and quota bounds.
    /// - Stage B (`Fill`): fill remaining seats up to `cap` from candidates
    ///   passing the full challenger gate, respecting `eff_max` and reserving
    ///   seats for unmet `eff_min` deficits when `rem <= total_deficit()`.
    /// - Stage C (`Backfill`): if `Fill` ends with `|S| < cap` and candidates
    ///   were deferred solely for min-reservation, backfill by rank checking
    ///   only `eff_max` and exact orthogonality, then report any remaining
    ///   `FieldGroupQuotaShortfall`s without failing the slice.
    pub(super) fn select_prefix(
        &self,
        partial_end: Option<usize>,
        resume: Option<(&RollingPosition, &[i64])>,
        continuation: Option<FillResume>,
        mut compare: impl FnMut(&[i64], &[i64], f64) -> Result<WaveConflicts>,
        mut checkpoint: impl FnMut(&RollingPosition, &[i64]) -> Result<()>,
    ) -> Result<SelectionStep> {
        let fill_end = partial_end.unwrap_or(self.ranked.len());
        let prev: HashSet<_> = self.previous.iter().copied().collect();
        let excluded: HashSet<_> = self.spec.exclude_ids.iter().copied().collect();
        let goal = retain_goal(
            self.spec.max_factors,
            self.rolling.max_replacements,
            prev.len(),
        );
        let cap = self.spec.max_factors.unwrap_or(usize::MAX);
        let mut digest = Sha256::new();
        digest.update(b"hysteresis_v3");
        if self.spec.uses_cne5() {
            digest.update(serde_json::to_vec(&(&self.spec.cne5, self.spec.sort_by))?);
        }
        if let Some(end) = partial_end {
            digest.update(b"partial");
            digest.update((end as u64).to_le_bytes());
        }
        digest.update((goal as u64).to_le_bytes());
        digest.update(serde_json::to_vec(&self.spec.field_group_quotas)?);
        for id in self.previous {
            digest.update(id.to_le_bytes());
        }
        let mut eligible = HashMap::with_capacity(self.ranked.len());
        let mut groups_by_id: HashMap<i64, &[FieldGroup]> =
            HashMap::with_capacity(self.ranked.len());
        for item in self.ranked {
            let id = item.factor_id;
            let not_excluded = !excluded.contains(&id);
            let retain = not_excluded
                && prev.contains(&id)
                && passes_incumbent_retain_gate(
                    item,
                    self.spec,
                    self.rolling,
                    self.ann,
                    self.study_fee_bps,
                );
            let fill = not_excluded
                && passes_challenger_gate(item, self.spec, self.ann, self.study_fee_bps);
            eligible.insert(id, Eligibility { retain, fill });
            groups_by_id.insert(id, item.field_groups.as_slice());
            digest.update(id.to_le_bytes());
            digest.update([(u8::from(retain) << 1) | u8::from(fill)]);
            digest.update((item.field_groups.len() as u64).to_le_bytes());
            for g in &item.field_groups {
                digest.update([*g as u8]);
            }
        }
        let mut cursor = RollingPosition {
            ranking_digest: format!("{:x}", digest.finalize()),
            phase: if goal > 0 {
                RollingPhase::Retain
            } else {
                RollingPhase::Fill
            },
            next: 0,
            backfill_candidates: Vec::new(),
        };
        let mut chosen = HashSet::new();
        let mut selected: Vec<_> = self
            .spec
            .include_ids
            .iter()
            .copied()
            .filter(|id| !excluded.contains(id) && eligible.contains_key(id) && chosen.insert(*id))
            .collect();
        if let Some(more) = continuation {
            cursor.phase = RollingPhase::Fill;
            cursor.next = more.next;
            cursor.backfill_candidates = more.deferred;
            selected = more.selected;
            chosen.extend(selected.iter().copied());
        } else if let Some((saved, ids)) = resume
            && saved.ranking_digest == cursor.ranking_digest
        {
            let max_next = match saved.phase {
                RollingPhase::Backfill => saved.backfill_candidates.len(),
                RollingPhase::Retain => self.ranked.len(),
                RollingPhase::Fill => fill_end,
            };
            if saved.next > max_next
                || (partial_end.is_some() && saved.phase == RollingPhase::Backfill)
                || saved.backfill_candidates.iter().any(|&idx| idx >= fill_end)
                || !ids.starts_with(&selected)
                || ids[selected.len()..]
                    .iter()
                    .any(|id| !eligible.contains_key(id) || !chosen.insert(*id))
            {
                return Err(invalid("invalid rolling selection cursor"));
            }
            selected = ids.to_vec();
            cursor = saved.clone();
        }
        let mut tracker = quota::rebuild_tracker_for_ids(self.spec, &selected, &groups_by_id)?;
        let mut retained = prev.intersection(&chosen).count();
        while selected.len() < cap {
            match cursor.phase {
                RollingPhase::Retain => {
                    if retained >= goal || cursor.next == self.ranked.len() {
                        cursor.phase = RollingPhase::Fill;
                        cursor.next = 0;
                        continue;
                    }
                }
                RollingPhase::Fill => {
                    if cursor.next == fill_end {
                        if partial_end.is_some() {
                            return Ok(SelectionStep::Extend(FillResume {
                                next: cursor.next,
                                selected,
                                deferred: cursor.backfill_candidates,
                            }));
                        }
                        if cursor.backfill_candidates.is_empty() {
                            break;
                        }
                        cursor.backfill_candidates.sort_unstable();
                        cursor.backfill_candidates.dedup();
                        cursor.phase = RollingPhase::Backfill;
                        cursor.next = 0;
                        continue;
                    }
                }
                RollingPhase::Backfill => {
                    if cursor.next == cursor.backfill_candidates.len() {
                        break;
                    }
                }
            }
            let retaining = cursor.phase == RollingPhase::Retain;
            let backfill = cursor.phase == RollingPhase::Backfill;
            let total_len = match cursor.phase {
                RollingPhase::Backfill => cursor.backfill_candidates.len(),
                RollingPhase::Retain => self.ranked.len(),
                RollingPhase::Fill => fill_end,
            };
            let mut quota = cap - selected.len();
            if retaining {
                quota = quota.min(goal - retained);
            }
            // Start with just enough candidates to fill the quota. After a
            // rejection, amortize the scan over a full wave, even for one slot.
            // Derive this hint from persisted state so a restart batches identically.
            let prev_rejected = cursor.next > 0 && {
                let prev_idx = if backfill {
                    cursor.backfill_candidates[cursor.next - 1]
                } else {
                    cursor.next - 1
                };
                !chosen.contains(&self.ranked[prev_idx].factor_id)
            };
            let width = match self.spec.max_abs_rank_corr {
                Some(_) if prev_rejected && !selected.is_empty() => EXACT_ORTH_WAVE,
                Some(_) => EXACT_ORTH_WAVE.min(quota),
                None => quota,
            };
            let wave_start = cursor.next;
            let mut wave_entries: Vec<(i64, usize)> = Vec::with_capacity(width.min(total_len));
            let mut positions = Vec::new();
            let mut wave_deferred: Vec<(usize, usize)> = Vec::new();
            while wave_entries.len() < width && cursor.next < total_len {
                let ranked_idx = if backfill {
                    cursor.backfill_candidates[cursor.next]
                } else {
                    cursor.next
                };
                cursor.next += 1;
                let id = self.ranked[ranked_idx].factor_id;
                let flags = eligible[&id];
                let allowed = if retaining { flags.retain } else { flags.fill };
                if chosen.contains(&id) || !allowed {
                    continue;
                }
                match quota::admit_decision(&tracker, groups_by_id[&id], backfill) {
                    quota::AdmitDecision::RejectUpper => continue,
                    quota::AdmitDecision::DeferForBackfill => {
                        if cursor.phase == RollingPhase::Fill {
                            wave_deferred.push((ranked_idx, cursor.next));
                        }
                        continue;
                    }
                    quota::AdmitDecision::Allow => {
                        wave_entries.push((id, ranked_idx));
                        if width > quota {
                            positions.push(cursor.next);
                        }
                    }
                }
            }
            // Admission for a whole wave uses the quota state at its start.
            // A multi-label winner can release several reserved seats. Do not
            // accidentally open a new quota wave at a report batch boundary.
            if partial_end.is_some()
                && cursor.phase == RollingPhase::Fill
                && !self.spec.field_group_quotas.is_empty()
                && wave_entries.len() < width
            {
                return Ok(SelectionStep::Extend(FillResume {
                    next: wave_start,
                    selected,
                    deferred: cursor.backfill_candidates,
                }));
            }
            if wave_entries.is_empty() {
                if cursor.phase == RollingPhase::Fill && !wave_deferred.is_empty() {
                    cursor
                        .backfill_candidates
                        .extend(wave_deferred.into_iter().map(|(idx, _)| idx));
                }
                continue;
            }
            let mut conflicts = WaveConflicts::default();
            if let Some(limit) = self.spec.max_abs_rank_corr {
                if !selected.is_empty() {
                    let wave_ids: Vec<i64> = wave_entries.iter().map(|&(id, _)| id).collect();
                    let precheck = compare(&wave_ids, &selected, limit)?;
                    let mut survivors = Vec::with_capacity(wave_entries.len());
                    for (i, entry) in wave_entries.into_iter().enumerate() {
                        if precheck.conflicts(entry.0, &[]) {
                            continue;
                        }
                        survivors.push(entry);
                        // Only commit the prefix we actually decide. If peers
                        // conflict, the next wave resumes at the untouched suffix.
                        if survivors.len() == quota && !positions.is_empty() {
                            cursor.next = positions[i];
                            break;
                        }
                    }
                    wave_entries = survivors;
                }
                if wave_entries.len() > 1 {
                    let wave_ids: Vec<i64> = wave_entries.iter().map(|&(id, _)| id).collect();
                    conflicts = compare(&wave_ids, &[], limit)?;
                }
            }
            if cursor.phase == RollingPhase::Fill {
                for (ranked_idx, pos) in wave_deferred {
                    if pos <= cursor.next {
                        cursor.backfill_candidates.push(ranked_idx);
                    }
                }
            }
            let before = selected.len();
            for (id, ranked_idx) in wave_entries {
                if selected.len() >= cap || (retaining && retained >= goal) {
                    break;
                }
                if conflicts.conflicts(id, &selected[before..]) {
                    continue;
                }
                match quota::admit_decision(&tracker, groups_by_id[&id], backfill) {
                    quota::AdmitDecision::RejectUpper => continue,
                    quota::AdmitDecision::DeferForBackfill => {
                        if cursor.phase == RollingPhase::Fill {
                            cursor.backfill_candidates.push(ranked_idx);
                        }
                        continue;
                    }
                    quota::AdmitDecision::Allow => {
                        chosen.insert(id);
                        selected.push(id);
                        tracker.record(groups_by_id[&id]);
                        if prev.contains(&id) {
                            retained += 1;
                        }
                    }
                }
            }
            checkpoint(&cursor, &selected)?;
        }
        Ok(SelectionStep::Complete(selected, tracker.shortfalls()))
    }
}

/// Derive the overlap from IDs after a restore as well as on the initial pass.
/// This avoids serializing floating-point results through a checkpoint.
pub(super) fn changes(prev: &[i64], selected: &[i64]) -> (usize, Option<f64>) {
    if prev.is_empty() {
        return (0, None);
    }
    let old: HashSet<_> = prev.iter().copied().collect();
    let retained = selected.iter().filter(|id| old.contains(id)).count();
    let replaced = selected.len() - retained;
    (
        replaced,
        Some(retained as f64 / (old.len() + replaced) as f64),
    )
}
