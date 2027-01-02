use super::*;
use qsuite_storage::tasks::TaskStore;

pub(super) fn child(fixed: i64) -> CreateStudyFactorSetInput {
    serde_json::from_value(json!({
        "name":"selection", "spec":{"parent_set_id":fixed, "accepted_only":false, "rolling":{
        "step_bars":10,"window_bars":20,"eval_horizon":5,"auto_import_global":false}}
    }))
    .unwrap()
}

fn scope(study_id: i64) -> RollingSliceScope<'static> {
    RollingSliceScope {
        study_id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2025-12-31".parse().unwrap(),
        resolved_segment_end: "2026-01-31".parse().unwrap(),
        holdout_unlocked_at: None,
    }
}

#[test]
fn snapshot_candidates_require_membership_watermarks_and_live_eligibility() {
    let f = Fixture::new();
    let s = &f.store;
    let sid = s.resolve_study(Some("test")).unwrap().id;
    let a = test_range(s, "one").id;
    let first = accepted(s, a, "open");
    let last = accepted(s, a, "high");
    let fixed = s
        .import_arena_snapshot("test", &request("one", &[a]))
        .unwrap()
        .set_id
        .unwrap();
    let b = test_range(s, "two").id;
    let other = accepted(s, b, "low");
    let mut input = child(fixed);
    input.spec.include_ids = vec![other];
    let create = |input: &CreateStudyFactorSetInput| s.create_study_factor_set(Some("test"), input);
    assert!(
        create(&input)
            .unwrap_err()
            .to_string()
            .contains("include_ids")
    );
    input.spec.include_ids = vec![first];
    input.spec.parent_snapshot_version = Some(1);
    assert!(
        create(&input)
            .unwrap_err()
            .to_string()
            .contains("assigned by the server")
    );
    input.spec.parent_snapshot_version = None;
    input.spec.rolling.as_mut().unwrap().auto_import_global = true;
    assert!(
        create(&input)
            .unwrap_err()
            .to_string()
            .contains("auto_import_global")
    );
    input.spec.rolling.as_mut().unwrap().auto_import_global = false;
    let excluded = s
        .import_arena_snapshot("test", &request("two", &[b]))
        .unwrap()
        .set_id
        .unwrap();
    input.spec.exclude_set_ids = vec![excluded];
    let mut spec = create(&input).unwrap().set.spec;
    assert_eq!(spec.exclude_ids, [other]);
    assert!(spec.exclude_set_ids.is_empty());
    assert_eq!(
        spec.rolling.as_ref().unwrap().watermark_mode,
        Some(RollingWatermarkMode::SliceEnd)
    );
    let db = Connection::open(s.path()).unwrap();
    let scope = scope(sid);
    let ids = |spec: &FactorSetFilterSpec| {
        s.rolling_slice_candidates(&scope, spec)
            .unwrap()
            .into_iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&spec), [first, last]);
    assert!(s.rolling_slice_candidates(&scope, &input.spec).is_err());
    db.execute(
        "UPDATE factors SET discovery_end_date='2024-01-01' WHERE id=?",
        [first],
    )
    .unwrap();
    let early = RollingSliceScope {
        window_end: "2025-12-30".parse().unwrap(),
        ..scope
    };
    assert!(
        s.rolling_slice_candidates(&early, &spec)
            .unwrap()
            .is_empty()
    );
    db.execute(
        "UPDATE factors SET discovery_end_date='2026-01-01' WHERE id=?",
        [last],
    )
    .unwrap();
    assert_eq!(ids(&spec), [first]);
    db.execute(
        "UPDATE factors SET discovery_end_date=NULL WHERE id=?",
        [last],
    )
    .unwrap();
    assert_eq!(ids(&spec), [first]);
    spec.exclude_ids.push(first);
    assert!(ids(&spec).is_empty());
    spec.exclude_ids.clear();
    spec.accepted_only = true;
    assert!(ids(&spec).is_empty());
    s.attach_factor_to_study(sid, first, StudyFactorOrigin::Manual)
        .unwrap();
    let mixed = s.get_study_factor_set(Some("test"), fixed).unwrap();
    assert_eq!(mixed.unattached_ids, [last]);
    assert_eq!(mixed.items.len(), 2);
    spec.accepted_only = false;
    assert!(ids(&spec).is_empty());
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE factor_id=?",
        [first],
    )
    .unwrap();
    spec.accepted_only = true;
    assert_eq!(ids(&spec), [first]);
    s.set_curation_override(&first.to_string(), Some(CurationOverride::ForceSkip))
        .unwrap();
    assert!(ids(&spec).is_empty());
    db.execute(
        "UPDATE factors SET expr_hash='corrupted' WHERE id=?",
        [first],
    )
    .unwrap();
    assert!(matches!(
        s.rolling_slice_candidates(&scope, &spec),
        Err(FactorServiceError::Conflict(_))
    ));
}

#[test]
fn publication_rechecks_queued_version_and_rejected_members_before_attaching_winners() {
    let f = Fixture::new();
    let s = &f.store;
    let sid = s.resolve_study(Some("test")).unwrap().id;
    let a = test_range(s, "one").id;
    let first = accepted(s, a, "open");
    let last = accepted(s, a, "high");
    let fixed = s
        .import_arena_snapshot("test", &request("fixed", &[a]))
        .unwrap()
        .set_id
        .unwrap();
    let set = s
        .create_study_factor_set(Some("test"), &child(fixed))
        .unwrap();
    let added = accepted(s, a, "low");
    s.update_mining_arena_factor_status(
        "one",
        &first.to_string(),
        MiningArenaFactorStatus::Rejected,
        None,
    )
    .unwrap();
    let preview = s.import_arena_snapshot("test", &refresh(fixed)).unwrap();
    let report = s
        .import_arena_snapshot("test", &apply(&refresh(fixed), &preview))
        .unwrap();
    assert_eq!(report.removed_ids, [first]);
    assert_eq!(report.added_ids, [added]);
    let stamp = "2026-01-01T00:00:00Z";
    assert!(matches!(
        s.write_tx(|tx| FactorService::cancel_and_delete_study_factor_set_in(
            tx,
            Some("test"),
            fixed,
            stamp
        )),
        Err(FactorServiceError::Conflict(_))
    ));
    let claimed = s
        .write_tx(|tx| Ok(TaskStore::claim_next_task_in(tx, 1, stamp)?.unwrap()))
        .unwrap();
    assert_eq!(set.task_id, Some(claimed.task_id));
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE study_factor_sets SET archived_at=? WHERE id=?",
        params![stamp, fixed],
    )
    .unwrap();
    let spec = s
        .get_study_factor_set(Some("test"), set.set.id)
        .unwrap()
        .set
        .spec;
    let candidates = s.rolling_slice_candidates(&scope(sid), &spec).unwrap();
    assert_eq!(
        candidates.iter().map(|c| c.factor_id).collect::<Vec<_>>(),
        [first, last]
    );
    let publish = |ids| {
        s.complete_rolling_factor_set_build(
            claimed.task_id,
            claimed.run_epoch,
            sid,
            1,
            set.set.id,
            &[FactorSetSliceRecord {
                cne5: None,
                set_id: set.set.id,
                segment_seq: 1,
                slice_seq: 0,
                window_start: "2025-11-28".into(),
                window_end: "2025-12-31".into(),
                effective_date: "2026-01-09".into(),
                eval_config_hash: "hash".into(),
                factor_ids: ids,
                field_group_counts: Default::default(),
                quota_shortfalls: Vec::new(),
                replaced_count: 0,
                jaccard_prev: None,
                created_at: String::new(),
            }],
            Some("hash"),
        )
    };
    assert!(publish(vec![added]).is_err());
    assert!(matches!(
        publish(vec![first, added]),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    s.attach_factor_to_study(sid, last, StudyFactorOrigin::Manual)
        .unwrap();
    db.execute(
        "UPDATE study_factors SET status='rejected' WHERE factor_id=?",
        [last],
    )
    .unwrap();
    assert!(publish(vec![first, last]).is_err());
    assert!(
        !db.prepare("SELECT 1 FROM study_factor_set_slices")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert!(
        !db.prepare("SELECT 1 FROM study_factors WHERE factor_id IN (?,?)")
            .unwrap()
            .exists([first, added])
            .unwrap()
    );
    assert!(publish(vec![first]).unwrap());
    assert!(db.prepare("SELECT 1 FROM study_factors WHERE factor_id=? AND status='evaluated' AND origin='seeded'").unwrap().exists([first]).unwrap());
    assert_fk(&db);
}

#[test]
fn a_removed_mandatory_member_blocks_only_requested_rebuilds() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "source").id;
    let mandatory = accepted(s, a, "open");
    let keep = accepted(s, a, "close");
    let fixed = s
        .import_arena_snapshot("test", &request("fixed", &[a]))
        .unwrap()
        .set_id
        .unwrap();
    let mut input = child(fixed);
    input.spec.include_ids = vec![mandatory];
    let old = s.create_study_factor_set(Some("test"), &input).unwrap();
    s.update_mining_arena_factor_status(
        "source",
        &mandatory.to_string(),
        MiningArenaFactorStatus::Rejected,
        None,
    )
    .unwrap();
    let preview = s.import_arena_snapshot("test", &refresh(fixed)).unwrap();
    let rebuild = ArenaSnapshotRequest {
        rebuild_set_ids: vec![old.set.id],
        ..refresh(fixed)
    };
    for req in [&rebuild, &apply(&rebuild, &preview)] {
        let error = s.import_arena_snapshot("test", req).unwrap_err();
        assert!(error.to_string().contains("include_ids"), "{error}");
    }
    let current = s.get_study_factor_set(Some("test"), fixed).unwrap();
    assert_eq!(current.set.snapshot_version, Some(1));
    assert_eq!(current.set.factor_count, 2);
    let next = s
        .import_arena_snapshot("test", &apply(&refresh(fixed), &preview))
        .unwrap();
    assert_eq!(next.unchanged_ids, [keep]);
    assert_eq!(next.version, 2);
    assert!(next.rebuilds.is_empty());
    assert_eq!(
        s.get_study_factor_set(Some("test"), old.set.id)
            .unwrap()
            .set
            .spec
            .include_ids,
        [mandatory]
    );
}
