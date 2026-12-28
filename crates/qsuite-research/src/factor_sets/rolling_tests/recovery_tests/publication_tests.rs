use super::*;
use qsuite_factor_service::UpdateStudyInput;

fn policy(build: &Build, ignore: bool) {
    build
        .store
        .update_study(
            "rolling-recovery",
            UpdateStudyInput {
                ignore_discovery_watermark: Some(ignore),
                ..Default::default()
            },
        )
        .unwrap();
}

fn loose_build() -> Build {
    let build = Build::new();
    policy(&build, true);
    assert_eq!(add_factor(&build.store, "close - open", "2024-02-07"), 6);
    build
}

#[test]
fn tightening_before_restart_cannot_replace_a_completed_selection() {
    let mut build = loose_build();
    let checkpoint = build.interrupt(4, None);
    assert!(checkpoint.completed.iter().any(|w| w.selected.contains(&6)));
    policy(&build, false);
    let stale = build.restart();
    let plan = build.plan();
    assert!(!plan.rolling_published);
    let result = build.run_stale(plan);
    assert!(
        matches!(result, Err(FactorServiceError::StudyBoundaryViolation(ref msg)) if msg.contains("factor #6") && msg.contains("2024-02-06")),
        "{result:?}"
    );
    let resumed = build.plan();
    assert_eq!(resumed.commit_seq, stale.commit_seq);
    assert_eq!(resumed.rolling_progress, Some(checkpoint));
    let detail = build
        .store
        .get_study_factor_set(None, resumed.set_id)
        .unwrap();
    assert!(detail.slices.is_empty() && detail.factor_ids.is_empty());
    assert!(
        build
            .store
            .get_factor_in_study(Some(resumed.study.id), "6")
            .is_err()
    );
}

#[test]
fn publication_before_restart_is_acknowledged_without_new_work() {
    let mut build = loose_build();
    let result = build.finish();
    assert!(result.factor_ids.contains(&6));
    policy(&build, false);
    let old = build.restart();
    assert!(old.rolling_published);
    assert!(build.run_stale(old).unwrap().is_none());
    let plan = build.plan();
    build.backend.comparisons.clear();
    build.backend.inner.evaluated_ids.clear();
    build.backend.inner.eval_config_hash.clear();
    let resumed = build.finish();
    assert_eq!(resumed.slices, result.slices);
    assert_eq!(resumed.factor_ids, result.factor_ids);
    assert_eq!(resumed.quota_shortfalls, result.quota_shortfalls);
    assert_eq!(build.plan().commit_seq, plan.commit_seq);
    assert_eq!(build.plan().rolling_progress, plan.rolling_progress);
    assert!(build.backend.inner.eval_config_hash.is_empty());
    assert!(build.backend.comparisons.is_empty());
    assert!(build.backend.inner.evaluated_ids.is_empty());
    assert_eq!(
        build
            .store
            .get_factor_in_study(Some(plan.study.id), "6")
            .unwrap()
            .status,
        qsuite_factor_service::FactorStatus::Evaluated
    );
}
