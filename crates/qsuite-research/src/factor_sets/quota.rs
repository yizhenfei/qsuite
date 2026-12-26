use super::*;
use qsuite_factor::FieldGroup;
pub(super) use qsuite_factor_service::{QuotaTracker, select_indices_with_quotas};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdmitDecision {
    Allow,
    DeferForBackfill,
    RejectUpper,
}

pub(super) fn build_tracker(spec: &FactorSetFilterSpec) -> Result<QuotaTracker> {
    let quotas = spec.resolved_field_group_quotas().map_err(invalid)?;
    Ok(QuotaTracker::new(quotas, spec.max_factors))
}

pub(super) fn rebuild_tracker_for_ids(
    spec: &FactorSetFilterSpec,
    selected: &[i64],
    groups_by_id: &HashMap<i64, &[FieldGroup]>,
) -> Result<QuotaTracker> {
    let mut tracker = build_tracker(spec)?;
    for id in selected {
        if let Some(groups) = groups_by_id.get(id) {
            tracker.record(groups);
        }
    }
    Ok(tracker)
}

pub(super) fn admit_decision(
    tracker: &QuotaTracker,
    groups: &[FieldGroup],
    backfill: bool,
) -> AdmitDecision {
    if !tracker.can_admit_upper(groups) {
        AdmitDecision::RejectUpper
    } else if !backfill && tracker.is_min_reserved_mode() && !tracker.helps_deficit(groups) {
        AdmitDecision::DeferForBackfill
    } else {
        AdmitDecision::Allow
    }
}
