use super::{Fixture, binding, study_input};
use crate::*;
use qsuite_core::MarketDomain;
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use rusqlite::{Connection, OpenFlags, params, types::Value};
use serde_json::json;

const NOW: &str = "2025-03-01T00:00:00Z";
const END: &str = "2024-12-31";
const LATE: &str = "2025-01-01";

struct Build {
    db: Fixture,
    study: i64,
    set: i64,
    task: i64,
    epoch: i64,
}

impl Build {
    fn new(mut spec: serde_json::Value) -> Self {
        let db = Fixture::empty();
        let store = &db.store;
        let segments = [
            StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-09-11".into(),
                end_date: Some(END.into()),
            },
            StudySegmentInput {
                name: "Holdout".into(),
                start_date: LATE.into(),
                end_date: Some("2025-02-11".into()),
            },
        ];
        let phases = [
            binding(PhaseKind::FactorScreening, 1),
            binding(PhaseKind::FactorCombine, 1),
            binding(PhaseKind::HoldoutAudit, 2),
        ];
        let mut input = study_input("rolling", &segments, &phases);
        input.ignore_discovery_watermark = true;
        input.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
        let study = store.create_study(input).unwrap().id;
        spec["rolling"] = json!({"step_bars": 20, "window_bars": 40, "eval_horizon": 5});
        spec["field_group_quotas"] = json!({"intraday": {"min": 1}});
        let created = store
            .create_study_factor_set(
                Some("rolling"),
                &serde_json::from_value(json!({"name": "selection", "spec": spec})).unwrap(),
            )
            .unwrap();
        let task = created.task_id.unwrap();
        let epoch = store
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
                assert_eq!(claimed.task_id, task);
                TaskStore::add_task_core_secs_in(tx, task, claimed.run_epoch, 3.5, NOW)?;
                Ok(claimed.run_epoch)
            })
            .unwrap();
        Self {
            db,
            study,
            set: created.set.id,
            task,
            epoch,
        }
    }

    fn factor(&self, expr: &str, date: Option<&str>) -> i64 {
        let checked =
            qsuite_factor::compile_expr(MarketDomain::CnA, &format!("[steps]\noutput='{expr}'"))
                .unwrap();
        let CreateFactorOutcome::Created { factor } = self
            .db
            .store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: date.map(|raw| raw.parse().unwrap()),
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        else {
            panic!("expected a fresh expression")
        };
        factor.id
    }

    fn slice(&self, seq: usize, ids: &[i64]) -> FactorSetSliceRecord {
        let (segment_seq, window_end, effective_date) = [
            (1, "2024-11-25", "2024-12-03"),
            (1, "2024-12-20", "2024-12-30"),
            (2, "2025-01-07", "2025-01-15"),
            (2, "2025-02-03", "2025-02-11"),
        ][seq];
        FactorSetSliceRecord {
            cne5: None,
            set_id: self.set,
            segment_seq,
            slice_seq: seq,
            window_start: "2024-09-11".into(),
            window_end: window_end.into(),
            effective_date: effective_date.into(),
            eval_config_hash: format!("window-{seq}"),
            factor_ids: ids.to_vec(),
            field_group_counts: Default::default(),
            quota_shortfalls: vec![FieldGroupQuotaShortfall {
                field_group: FieldGroup::Intraday,
                required_min: 1,
                actual_count: 0,
            }],
            replaced_count: 0,
            jaccard_prev: None,
            created_at: String::new(),
        }
    }

    fn strict(&self) {
        let updated = self
            .db
            .store
            .update_study("rolling", strict_policy())
            .unwrap();
        assert!(!updated.ignore_discovery_watermark);
        assert!(updated.segments[1].unlocked_at.is_none());
    }

    fn publish(&self, slices: &[FactorSetSliceRecord]) -> Result<bool, FactorServiceError> {
        self.db.store.complete_rolling_factor_set_build(
            self.task,
            self.epoch,
            self.study,
            1,
            self.set,
            slices,
            Some(&slices.last().unwrap().eval_config_hash),
        )
    }

    fn claim_retry(&mut self) {
        let source = self.task;
        let store = &self.db.store;
        let claimed = store
            .write_tx(|tx| {
                let retry = TaskStore::create_task_in(
                    tx,
                    TaskKind::FactorSet,
                    "retry",
                    Some(self.study),
                    TaskPriority::Normal,
                    Some(source),
                    NOW,
                )?;
                tx.execute(
                    "INSERT INTO study_factor_set_tasks(task_id,study_id,set_id,segment_seq)
                     SELECT ?1,study_id,set_id,segment_seq FROM study_factor_set_tasks WHERE task_id=?2",
                    params![retry, source],
                )?;
                tx.execute(
                    "UPDATE tasks SET progress_unit='切片' WHERE task_id=?",
                    [retry],
                )?;
                Ok(TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap())
            })
            .unwrap();

        self.task = claimed.task_id;
        self.epoch = claimed.run_epoch;
    }

    fn finish(&self, status: TaskStatus) {
        self.db
            .store
            .write_tx(|tx| {
                let task = TaskStore::get_task_in(tx, self.task)?.unwrap();
                TaskStore::transition_task_state_in(
                    tx,
                    self.task,
                    task.state_version,
                    status,
                    NOW,
                )?;
                Ok(())
            })
            .unwrap();
    }

    // Reopen independently so assertions include the committed quota, last
    // window, associations, task progress, checkpoint and accounting rows.
    fn persisted(&self) -> Vec<Vec<Vec<Value>>> {
        let db =
            Connection::open_with_flags(self.db.store.path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        [
            "study_factor_sets",
            "study_factor_set_slices",
            "study_factor_set_items",
            "study_factors",
            "tasks",
            "task_checkpoints",
            "task_stats",
        ]
        .map(|table| {
            let mut stmt = db
                .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                .unwrap();
            let n = stmt.column_count();
            stmt.query_map([], |row| {
                (0..n)
                    .map(|i| row.get(i))
                    .collect::<rusqlite::Result<Vec<Value>>>()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
        })
        .into()
    }
}

fn strict_policy() -> UpdateStudyInput<'static> {
    UpdateStudyInput {
        ignore_discovery_watermark: Some(false),
        ..Default::default()
    }
}

fn assert_violation(err: FactorServiceError, id: i64, bound: &str) {
    let FactorServiceError::StudyBoundaryViolation(message) = err else {
        panic!("unexpected error {err}")
    };
    assert!(
        message.contains(&format!("factor #{id} discovery_end_date")),
        "{message}"
    );
    assert!(message.contains(bound), "{message}");
}

#[test]
fn concurrent_tightening_rejects_an_already_linked_member_outside_the_last_slice() {
    let build = Build::new(json!({}));
    let good = build.factor("open", Some(END));
    let late = build.factor("close", Some(LATE));
    build
        .db
        .store
        .attach_factor_to_study(build.study, late, StudyFactorOrigin::Seeded)
        .unwrap();
    let slices = [build.slice(0, &[good, late]), build.slice(1, &[good])];
    let before = build.persisted();
    // Keep the policy transaction open until the publisher has read the
    // previous committed study and is about to acquire the same writer.
    let error = std::thread::scope(|scope| {
        let (sender, reader) = std::sync::mpsc::sync_channel(0);
        let build = &build;
        let slices = &slices;
        let publisher = build
            .db
            .store
            .write_tx(|tx| {
                FactorService::update_study_in(tx, "rolling", strict_policy())?;
                let handle = scope.spawn(move || {
                    let plan = build.db.store.prepare_factor_set_build(build.task)?;
                    sender.send(plan.study.ignore_discovery_watermark).unwrap();
                    build.publish(slices)
                });
                assert!(reader.recv().unwrap());
                Ok(handle)
            })
            .unwrap();
        publisher.join().unwrap().unwrap_err()
    });
    assert_violation(error, late, END);
    assert_eq!(build.persisted(), before);
}

#[test]
fn inherited_complete_checkpoint_cannot_publish_after_tightening() {
    let mut build = Build::new(json!({}));
    let late = build.factor("low", Some(LATE));
    let slice = build.slice(0, &[late]);
    let saved = RollingBuildProgress {
        plan_digest: "plan".into(),
        current: None,
        position: None,
        completed: vec![RollingWindow {
            cne5: None,
            last_candidate_id: late,
            input_digest: "inputs".into(),
            eval_config_hash: Some(slice.eval_config_hash.clone()),
            selected: slice.factor_ids.clone(),
            quota_shortfalls: slice.quota_shortfalls.clone(),
        }],
    };
    let store = &build.db.store;
    assert!(
        store
            .record_rolling_progress(build.task, build.epoch, Some(1), 1, ROLLING_STAGE, &saved)
            .unwrap()
    );
    build.strict();
    let before = build.persisted();
    assert_violation(
        build.publish(std::slice::from_ref(&slice)).unwrap_err(),
        late,
        END,
    );
    assert_eq!(build.persisted(), before);
    build.finish(TaskStatus::Failed);
    let old_task = build.task;
    let old_epoch = build.epoch;
    build.claim_retry();
    let store = &build.db.store;
    assert!(
        !store
            .complete_rolling_factor_set_build(
                old_task,
                old_epoch,
                build.study,
                1,
                build.set,
                std::slice::from_ref(&slice),
                None
            )
            .unwrap()
    );
    assert_eq!(
        store
            .prepare_factor_set_build(build.task)
            .unwrap()
            .rolling_progress,
        Some(saved)
    );
    let before = build.persisted();
    assert_violation(build.publish(&[slice]).unwrap_err(), late, END);
    assert_eq!(build.persisted(), before);
}

#[test]
fn explicit_cap_blocks_null_and_later_dates_in_both_modes() {
    let cap = "2024-12-25";
    let build = Build::new(json!({"max_discovery_end_date": cap}));
    let on_cap = build.factor("close", Some(cap));
    let after = build.factor("high", Some("2024-12-26"));
    let undated = build.factor("low", None);
    let before = build.persisted();
    for strict in [false, true] {
        if strict {
            build.strict();
        }
        for id in [after, undated] {
            let err = build.publish(&[build.slice(0, &[on_cap, id])]).unwrap_err();
            assert_violation(err, id, "max_discovery_end_date 2024-12-25");
            assert_eq!(build.persisted(), before);
        }
    }
    assert!(build.publish(&[build.slice(0, &[on_cap])]).unwrap());
}

#[test]
fn strict_segment_boundary_allows_equality_and_undated_members() {
    let build = Build::new(json!({"eval_end": "2024-12-25"}));
    let equal = build.factor("open", Some(END));
    let undated = build.factor("low", None);
    build.strict();
    let slice = build.slice(0, &[undated, equal]);
    assert!(build.publish(std::slice::from_ref(&slice)).unwrap());
    let saved = build.db.store.load_factor_set_slices(build.set).unwrap();
    assert_eq!(saved[0].factor_ids, slice.factor_ids);
    assert_eq!(saved[0].quota_shortfalls, slice.quota_shortfalls);
}

#[test]
fn continuation_preserves_prior_publication_but_checks_reselection_and_new_links() {
    let build = Build::new(json!({}));
    let old = build.factor("open", Some("2025-02-12"));
    let legal = build.factor("close", Some("2025-02-11"));
    let store = &build.db.store;
    assert!(build.publish(&[build.slice(0, &[old])]).unwrap());
    build.finish(TaskStatus::Completed);
    let original = build.persisted();
    build.strict();
    assert_eq!(build.persisted(), original);
    store.advance_study("rolling").unwrap();
    let append = |slices: &[FactorSetSliceRecord]| {
        store.append_rolling_factor_set_slices(build.study, build.set, 2, slices)
    };
    let before = build.persisted();
    let ok = build.slice(2, &[legal]);
    let mut invalid = build.slice(3, &[old]);
    invalid.quota_shortfalls.clear();
    let err = append(&[ok.clone(), invalid]).unwrap_err();
    assert_violation(err, old, "segment 2 end 2025-02-11");
    assert_eq!(build.persisted(), before);
    let saved = append(&[ok]).unwrap();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].factor_ids, [old]);
    assert_eq!(saved[1].factor_ids, [legal]);

    // The old slice remains, but rebuilding its missing study link would now
    // introduce an out-of-bounds factor even though the new slice is legal.
    store
        .write_tx(|tx| {
            assert_eq!(
                tx.execute(
                    "DELETE FROM study_factors WHERE study_id=?1 AND factor_id=?2",
                    params![build.study, old]
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    let before = build.persisted();
    assert_violation(
        append(&[build.slice(3, &[legal])]).unwrap_err(),
        old,
        "segment 2 end 2025-02-11",
    );
    assert_eq!(build.persisted(), before);

    // Simulate a rediscovery within the unlocked segment and retry the same
    // append. It must now restore the missing link without changing the prefix.
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET discovery_end_date=?1 WHERE id=?2",
                params![LATE, old],
            )?;
            Ok(())
        })
        .unwrap();
    let extended = append(&[build.slice(3, &[legal])]).unwrap();
    assert_eq!(extended[..2], saved);
    let restored = store
        .get_factor_in_study(Some(build.study), &old.to_string())
        .unwrap();
    assert_eq!(restored.status, FactorStatus::Evaluated);
}

#[test]
fn cancelled_selection_cannot_be_overwritten_through_a_retry_chain() {
    let mut build = Build::new(json!({}));
    let late = build.factor("open", Some(LATE));
    let good = build.factor("high", Some("2024-09-01"));
    let mut progress = RollingBuildProgress {
        plan_digest: "plan".into(),
        current: None,
        position: None,
        completed: vec![RollingWindow {
            cne5: None,
            last_candidate_id: good,
            input_digest: "both".into(),
            eval_config_hash: Some("before".into()),
            selected: vec![late, good],
            quota_shortfalls: Vec::new(),
        }],
    };
    let save = |build: &Build, p: &RollingBuildProgress| {
        build.db.store.record_rolling_progress(
            build.task,
            build.epoch,
            Some(1),
            1,
            ROLLING_STAGE,
            p,
        )
    };
    assert!(save(&build, &progress).unwrap());
    build.finish(TaskStatus::Cancelling);
    build.finish(TaskStatus::Cancelled);
    build.strict();
    progress.completed[0].selected = vec![good];
    for _ in 0..2 {
        build.claim_retry();
        let before = build.persisted();
        assert_violation(save(&build, &progress).unwrap_err(), late, END);
        assert_eq!(build.persisted(), before);
        build.finish(TaskStatus::Failed);
    }
}

#[test]
fn committed_single_member_retry_keeps_the_publication_even_if_the_spec_would_now_fail() {
    let mut build = Build::new(json!({"max_discovery_end_date":LATE}));
    let late = build.factor("low", Some(LATE));
    let alternative = build.factor("open", Some(END));
    let window = RollingWindow {
        cne5: None,
        last_candidate_id: alternative,
        input_digest: "before".into(),
        eval_config_hash: Some("window-0".into()),
        selected: vec![late],
        quota_shortfalls: Vec::new(),
    };
    let empty = RollingWindow {
        cne5: None,
        selected: Vec::new(),
        eval_config_hash: None,
        ..window.clone()
    };
    let cp = RollingBuildProgress {
        plan_digest: "plan".into(),
        current: None,
        position: None,
        completed: vec![window, empty],
    };
    assert!(
        build
            .db
            .store
            .record_rolling_progress(build.task, build.epoch, Some(1), 2, ROLLING_STAGE, &cp)
            .unwrap()
    );
    assert!(build.publish(&[build.slice(0, &[late])]).unwrap());
    build.strict();
    let saved = build.persisted();
    assert!(build.publish(&[build.slice(0, &[alternative])]).unwrap());
    assert_eq!(saved, build.persisted());
    build.finish(TaskStatus::Failed);
    build.claim_retry();
    let plan = build.db.store.prepare_factor_set_build(build.task).unwrap();
    assert!(plan.rolling_published);
    assert!(
        build
            .db
            .store
            .complete_rolling_factor_set_build(
                build.task,
                build.epoch,
                build.study,
                1,
                build.set,
                &[],
                None,
            )
            .unwrap()
    );
    build.finish(TaskStatus::Completed);
    assert_eq!(saved[..4], build.persisted()[..4]);
    let detail = build
        .db
        .store
        .get_study_factor_set(Some("rolling"), build.set)
        .unwrap();
    assert_eq!(detail.factor_ids, [late]);
    assert_eq!(detail.slices[0].factor_ids, [late]);
    assert_eq!(
        (detail.set.progress_done, detail.set.progress_total),
        (2, Some(2))
    );
}
