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

pub(super) fn passes_challenger_gate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    ann: f64,
) -> bool {
    passes_factor_set_scalar_with_ann(item, spec, ann)
        && spec
            .min_positive_year_ratio
            .is_none_or(|min| item.positive_year_ratio.is_some_and(|r| r >= min))
}

pub(super) fn passes_incumbent_retain_gate(
    item: &FactorSetItemSummary,
    spec: &FactorSetFilterSpec,
    rolling: &FactorSetRollingSpec,
    ann: f64,
) -> bool {
    passes_factor_set_incumbent_hygiene(item, spec)
        && net_head_excess(
            item.research.custom_head_ann_excess,
            item.research.custom_head_one_sided_turnover,
            rolling.eval_horizon,
            spec.resolved_round_trip_cost_bps(),
            ann,
        )
        .is_some_and(|v| v > 0.0)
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
    pub previous: &'a [i64],
    pub ranked: &'a [FactorSetItemSummary],
}

impl Selection<'_> {
    /// Two-stage dual-layer hysteresis selection:
    /// - Stage A (`Retain`): protect up to `goal = cap.saturating_sub(R)` (or
    ///   `prev.len().saturating_sub(R)` when `max_factors` is unset) incumbents
    ///   satisfying hygiene bounds and `net_head_excess > 0.0`, bypassing strict
    ///   challenger return/IR thresholds.
    /// - Stage B (`Fill`): fill any remaining seats up to `cap` (including
    ///   vacancies left by naturally retired incumbents) strictly from
    ///   candidates passing the full challenger gate, without capping total
    ///   newcomers at `R`.
    pub fn select(
        &self,
        resume: Option<(&RollingPosition, &[i64])>,
        mut compare: impl FnMut(&[i64], &[i64], f64) -> Result<WaveConflicts>,
        mut checkpoint: impl FnMut(&RollingPosition, &[i64]) -> Result<()>,
    ) -> Result<Vec<i64>> {
        let prev: HashSet<_> = self.previous.iter().copied().collect();
        let excluded: HashSet<_> = self.spec.exclude_ids.iter().copied().collect();
        let goal = retain_goal(
            self.spec.max_factors,
            self.rolling.max_replacements,
            prev.len(),
        );
        let cap = self.spec.max_factors.unwrap_or(usize::MAX);
        let mut digest = Sha256::new();
        digest.update(b"hysteresis_v2");
        digest.update((goal as u64).to_le_bytes());
        for id in self.previous {
            digest.update(id.to_le_bytes());
        }
        let mut eligible = HashMap::with_capacity(self.ranked.len());
        for item in self.ranked {
            let id = item.factor_id;
            let not_excluded = !excluded.contains(&id);
            let retain = not_excluded
                && prev.contains(&id)
                && passes_incumbent_retain_gate(item, self.spec, self.rolling, self.ann);
            let fill = not_excluded && passes_challenger_gate(item, self.spec, self.ann);
            eligible.insert(id, Eligibility { retain, fill });
            digest.update(id.to_le_bytes());
            digest.update([(u8::from(retain) << 1) | u8::from(fill)]);
        }
        let mut cursor = RollingPosition {
            ranking_digest: format!("{:x}", digest.finalize()),
            phase: if goal > 0 {
                RollingPhase::Retain
            } else {
                RollingPhase::Fill
            },
            next: 0,
        };
        let mut chosen = HashSet::new();
        let mut selected: Vec<_> = self
            .spec
            .include_ids
            .iter()
            .copied()
            .filter(|id| !excluded.contains(id) && eligible.contains_key(id) && chosen.insert(*id))
            .collect();
        if let Some((saved, ids)) = resume
            && saved.ranking_digest == cursor.ranking_digest
        {
            if saved.next > self.ranked.len()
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
        let mut retained = prev.intersection(&chosen).count();
        while selected.len() < cap {
            let retaining = cursor.phase == RollingPhase::Retain;
            if retaining && (retained >= goal || cursor.next == self.ranked.len()) {
                cursor.phase = RollingPhase::Fill;
                cursor.next = 0;
                continue;
            }
            if cursor.next == self.ranked.len() {
                break;
            }
            let mut quota = cap - selected.len();
            if retaining {
                quota = quota.min(goal - retained);
            }
            // Start with just enough candidates to fill the quota. After a
            // rejection, amortize the scan over a full wave, even for one slot.
            // Derive this hint from persisted state so a restart batches identically.
            let rejected =
                cursor.next > 0 && !chosen.contains(&self.ranked[cursor.next - 1].factor_id);
            let width = match self.spec.max_abs_rank_corr {
                Some(_) if rejected && !selected.is_empty() => EXACT_ORTH_WAVE,
                Some(_) => EXACT_ORTH_WAVE.min(quota),
                None => self.ranked.len().min(quota),
            };
            let mut wave = Vec::with_capacity(width);
            let mut positions = Vec::new();
            while wave.len() < width && cursor.next < self.ranked.len() {
                let id = self.ranked[cursor.next].factor_id;
                cursor.next += 1;
                let flags = eligible[&id];
                let allowed = if retaining { flags.retain } else { flags.fill };
                if chosen.contains(&id) || !allowed {
                    continue;
                }
                wave.push(id);
                if width > quota {
                    positions.push(cursor.next);
                }
            }
            if wave.is_empty() {
                continue;
            }
            let mut conflicts = WaveConflicts::default();
            if let Some(limit) = self.spec.max_abs_rank_corr {
                if !selected.is_empty() {
                    let precheck = compare(&wave, &selected, limit)?;
                    let mut survivors = Vec::with_capacity(wave.len());
                    for (i, id) in wave.into_iter().enumerate() {
                        if precheck.conflicts(id, &[]) {
                            continue;
                        }
                        survivors.push(id);
                        // Only commit the prefix we actually decide. If peers
                        // conflict, the next wave resumes at the untouched suffix.
                        if survivors.len() == quota && !positions.is_empty() {
                            cursor.next = positions[i];
                            break;
                        }
                    }
                    wave = survivors;
                }
                if wave.len() > 1 {
                    conflicts = compare(&wave, &[], limit)?;
                }
            }
            let before = selected.len();
            for id in wave {
                if conflicts.conflicts(id, &selected[before..]) {
                    continue;
                }
                chosen.insert(id);
                selected.push(id);
                if prev.contains(&id) {
                    retained += 1;
                }
            }
            checkpoint(&cursor, &selected)?;
        }
        Ok(selected)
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
