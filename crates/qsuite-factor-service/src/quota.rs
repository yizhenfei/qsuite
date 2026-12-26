use crate::{FieldGroup, FieldGroupQuotaShortfall, ResolvedFieldGroupQuota};
use std::collections::BTreeMap;

/// Multi-label field-group quota tracker that can be deterministically rebuilt from `selected`.
#[derive(Debug, Clone)]
pub struct QuotaTracker {
    quotas: BTreeMap<FieldGroup, ResolvedFieldGroupQuota>,
    counts: BTreeMap<FieldGroup, usize>,
    cap: Option<usize>,
    selected_count: usize,
}

impl QuotaTracker {
    pub fn new(quotas: BTreeMap<FieldGroup, ResolvedFieldGroupQuota>, cap: Option<usize>) -> Self {
        Self {
            quotas,
            counts: BTreeMap::new(),
            cap,
            selected_count: 0,
        }
    }

    pub fn has_quotas(&self) -> bool {
        !self.quotas.is_empty()
    }

    pub fn count(&self, group: FieldGroup) -> usize {
        self.counts.get(&group).copied().unwrap_or(0)
    }

    pub fn record(&mut self, groups: &[FieldGroup]) {
        self.selected_count = self.selected_count.saturating_add(1);
        let mut seen = 0u32;
        for &g in groups {
            let bit = 1u32 << (g as u8);
            if seen & bit == 0 {
                seen |= bit;
                let entry = self.counts.entry(g).or_insert(0);
                *entry = entry.saturating_add(1);
            }
        }
    }

    pub fn can_admit_upper(&self, groups: &[FieldGroup]) -> bool {
        if self.cap.is_some_and(|cap| self.selected_count >= cap) {
            return false;
        }
        for &g in groups {
            if self
                .quotas
                .get(&g)
                .and_then(|q| q.max)
                .is_some_and(|max| self.count(g) >= max)
            {
                return false;
            }
        }
        true
    }

    pub fn total_deficit(&self) -> usize {
        self.quotas
            .iter()
            .map(|(&g, q)| q.min.saturating_sub(self.count(g)))
            .fold(0usize, usize::saturating_add)
    }

    pub fn helps_deficit(&self, groups: &[FieldGroup]) -> bool {
        groups
            .iter()
            .any(|g| self.quotas.get(g).is_some_and(|q| self.count(*g) < q.min))
    }

    pub fn is_min_reserved_mode(&self) -> bool {
        self.cap
            .is_some_and(|cap| cap.saturating_sub(self.selected_count) <= self.total_deficit())
    }

    pub fn shortfalls(&self) -> Vec<FieldGroupQuotaShortfall> {
        self.quotas
            .iter()
            .filter_map(|(&field_group, q)| {
                let actual_count = self.count(field_group);
                (q.min > 0 && actual_count < q.min).then_some(FieldGroupQuotaShortfall {
                    field_group,
                    required_min: q.min,
                    actual_count,
                })
            })
            .collect()
    }
}

/// Aggregates multi-label field-group counts across a collection of factor group slices.
pub fn count_field_groups<'a>(
    items: impl IntoIterator<Item = &'a [FieldGroup]>,
) -> BTreeMap<FieldGroup, usize> {
    let mut counts = BTreeMap::new();
    for groups in items {
        let mut seen = 0u32;
        for &g in groups {
            let bit = 1u32 << (g as u8);
            if seen & bit == 0 {
                seen |= bit;
                let entry = counts.entry(g).or_insert(0usize);
                *entry = entry.saturating_add(1);
            }
        }
    }
    counts
}

/// Deterministic two-pass (min-reserved + best-effort backfill) selector for non-correlation paths.
pub fn select_indices_with_quotas<T>(
    items: &[T],
    groups_of: impl Fn(&T) -> &[FieldGroup],
    preselected: &[usize],
    quotas: BTreeMap<FieldGroup, ResolvedFieldGroupQuota>,
    cap: Option<usize>,
) -> (Vec<usize>, Vec<FieldGroupQuotaShortfall>) {
    let mut tracker = QuotaTracker::new(quotas, cap);
    let mut chosen = vec![false; items.len()];
    let mut selected = Vec::new();
    for &idx in preselected {
        if idx < items.len() && !chosen[idx] && cap.is_none_or(|limit| selected.len() < limit) {
            chosen[idx] = true;
            tracker.record(groups_of(&items[idx]));
            selected.push(idx);
        }
    }
    let mut deferred = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        if cap.is_some_and(|limit| selected.len() >= limit) {
            break;
        }
        if chosen[idx] {
            continue;
        }
        let groups = groups_of(item);
        if !tracker.can_admit_upper(groups) {
            continue;
        }
        if tracker.is_min_reserved_mode() && !tracker.helps_deficit(groups) {
            deferred.push(idx);
            continue;
        }
        chosen[idx] = true;
        tracker.record(groups);
        selected.push(idx);
    }
    if cap.is_none_or(|limit| selected.len() < limit) {
        for idx in deferred {
            if cap.is_some_and(|limit| selected.len() >= limit) {
                break;
            }
            let groups = groups_of(&items[idx]);
            if !tracker.can_admit_upper(groups) {
                continue;
            }
            chosen[idx] = true;
            tracker.record(groups);
            selected.push(idx);
        }
    }
    let shortfalls = tracker.shortfalls();
    (selected, shortfalls)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_tracker_preselected_cap_and_backfill_upper_bound() {
        let mut quotas = BTreeMap::new();
        quotas.insert(
            FieldGroup::Ohlcv,
            ResolvedFieldGroupQuota {
                min: 0,
                max: Some(2),
            },
        );
        quotas.insert(
            FieldGroup::Fundamental,
            ResolvedFieldGroupQuota { min: 2, max: None },
        );
        let items: Vec<Vec<FieldGroup>> = vec![
            vec![FieldGroup::Ohlcv, FieldGroup::Ohlcv], // duplicate group deduped
            vec![FieldGroup::Ohlcv],
            vec![FieldGroup::Ohlcv], // rejected during backfill by max=2
            vec![FieldGroup::Intraday],
            vec![FieldGroup::Intraday], // stops at cap=3 during backfill
            vec![FieldGroup::Fundamental],
        ];
        // Preselected index 0 (ohlcv) + cap=3:
        // Pass 1: rem=2 <= def=2 -> indices 1,2,3,4 deferred, index 5 (fundamental) admitted (selected=[0,5], rem=1).
        // Backfill: index 1 (ohlcv) admitted (ohlcv=2 hits max=2, selected=[0,5,1], rem=0), loop breaks at cap=3.
        let (picked, shortfalls) =
            select_indices_with_quotas(&items, |g| g.as_slice(), &[0], quotas.clone(), Some(3));
        assert_eq!(picked, vec![0, 5, 1]);
        assert_eq!(
            shortfalls,
            vec![FieldGroupQuotaShortfall {
                field_group: FieldGroup::Fundamental,
                required_min: 2,
                actual_count: 1,
            }]
        );

        // With fundamental.min=3 and cap=4: rem=3 <= def=3 immediately, so indices 1,2,3,4 are ALL deferred;
        // Pass 1 admits index 5 (fundamental=1); Backfill admits index 1 (ohlcv=2 hits max=2), rejects index 2
        // by upper bound inside backfill, admits index 3, and stops at cap=4 before index 4.
        let mut strict_quotas = quotas.clone();
        strict_quotas.insert(
            FieldGroup::Fundamental,
            ResolvedFieldGroupQuota { min: 3, max: None },
        );
        let (picked4, _) =
            select_indices_with_quotas(&items, |g| g.as_slice(), &[0], strict_quotas, Some(4));
        assert_eq!(picked4, vec![0, 5, 1, 3]);

        // Verify count_field_groups deduplicates repeated groups per item and can_admit_upper blocks at cap.
        let counts = count_field_groups(items.iter().map(Vec::as_slice));
        assert_eq!(counts.get(&FieldGroup::Ohlcv), Some(&3));
        let mut t = QuotaTracker::new(quotas, Some(1));
        assert!(t.has_quotas());
        assert!(t.can_admit_upper(&[FieldGroup::Intraday]));
        t.record(&[FieldGroup::Intraday]);
        assert!(!t.can_admit_upper(&[FieldGroup::Intraday]));
    }

    #[test]
    fn quota_tracker_total_deficit_saturates_without_overflow() {
        let huge = usize::MAX / 2 + 1;
        let mut quotas = BTreeMap::new();
        quotas.insert(
            FieldGroup::Ohlcv,
            ResolvedFieldGroupQuota {
                min: huge,
                max: None,
            },
        );
        quotas.insert(
            FieldGroup::Intraday,
            ResolvedFieldGroupQuota {
                min: huge,
                max: None,
            },
        );
        let tracker = QuotaTracker::new(quotas.clone(), Some(huge));
        assert_eq!(tracker.total_deficit(), usize::MAX);
        assert!(tracker.is_min_reserved_mode());
        let items = vec![vec![FieldGroup::Ohlcv], vec![FieldGroup::Fundamental]];
        let (picked, shortfalls) =
            select_indices_with_quotas(&items, |g| g.as_slice(), &[], quotas, Some(huge));
        assert_eq!(picked, vec![0, 1]);
        assert_eq!(shortfalls.len(), 2);
        assert_eq!(shortfalls[0].required_min, huge);
        assert_eq!(shortfalls[0].actual_count, 1);
    }
}
