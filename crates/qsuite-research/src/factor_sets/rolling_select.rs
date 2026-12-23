use super::*;
use rolling_corr::WaveConflicts;

pub(super) struct Selection<'a> {
    pub spec: &'a FactorSetFilterSpec,
    pub rolling: &'a FactorSetRollingSpec,
    pub ann: f64,
    pub previous: &'a [i64],
    pub ranked: &'a [FactorSetItemSummary],
}

impl Selection<'_> {
    /// Keep the two passes separate. An incumbent ineligible for preferential
    /// retention may still qualify in the normal ranking pass.
    pub fn select(
        &self,
        resume: Option<(&RollingPosition, &[i64])>,
        mut compare: impl FnMut(&[i64], &[i64], f64) -> Result<WaveConflicts>,
        mut checkpoint: impl FnMut(&RollingPosition, &[i64]) -> Result<()>,
    ) -> Result<Vec<i64>> {
        let prev: HashSet<_> = self.previous.iter().copied().collect();
        let max_new = self.rolling.max_replacements.filter(|_| !prev.is_empty());
        let goal = max_new.map_or(0, |n| prev.len().saturating_sub(n));
        let cap = self.spec.max_factors.unwrap_or(usize::MAX);
        let mut digest = Sha256::new();
        for id in self.previous {
            digest.update(id.to_le_bytes());
        }
        let mut eligible = HashMap::with_capacity(self.ranked.len());
        for item in self.ranked {
            let id = item.factor_id;
            let retain = prev.contains(&id)
                && net_head_excess(
                    item.research.custom_head_ann_excess,
                    item.research.custom_head_one_sided_turnover,
                    self.rolling.eval_horizon,
                    self.spec.resolved_round_trip_cost_bps(),
                    self.ann,
                )
                .is_none_or(|v| v > 0.);
            eligible.insert(id, retain);
            digest.update(id.to_le_bytes());
            digest.update([u8::from(retain)]);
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
            .filter(|id| eligible.contains_key(id) && chosen.insert(*id))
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
        let mut added = selected.len() - retained;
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
            let mut width = if self.spec.max_abs_rank_corr.is_some() {
                EXACT_ORTH_WAVE
            } else {
                self.ranked.len()
            }
            .min(cap - selected.len());
            if retaining {
                width = width.min(goal - retained);
            }
            let mut wave = Vec::with_capacity(width);
            while wave.len() < width && cursor.next < self.ranked.len() {
                let id = self.ranked[cursor.next].factor_id;
                cursor.next += 1;
                if chosen.contains(&id)
                    || (retaining && !eligible[&id])
                    || (!prev.contains(&id) && max_new.is_some_and(|n| added >= n))
                {
                    continue;
                }
                wave.push(id);
            }
            if wave.is_empty() {
                continue;
            }
            let conflicts = match self.spec.max_abs_rank_corr {
                Some(limit) => compare(&wave, &selected, limit)?,
                None => WaveConflicts::default(),
            };
            let before = selected.len();
            for id in wave {
                let incumbent = prev.contains(&id);
                if (!incumbent && max_new.is_some_and(|n| added >= n))
                    || conflicts.conflicts(id, &selected[before..])
                {
                    continue;
                }
                chosen.insert(id);
                selected.push(id);
                if incumbent {
                    retained += 1;
                } else {
                    added += 1;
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
