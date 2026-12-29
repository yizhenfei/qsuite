use super::*;
use qsuite_core::MarketDomain;
use qsuite_data_engine::DataEngine;
use qsuite_storage::tasks::TaskStore;
use qsuite_worker_proto::{
    ComputeKind, ComputeRequest, ComputeResponse, KernelBackend, KernelSession, ProtoError,
};
use serde_json::{Value, json};
use std::sync::atomic::AtomicBool;

mod arena_snapshot;
mod dimensions;
mod elapsed;
mod publication;
mod scope_universe;
mod seed_checkpoint;

const STUDY: &str = "discovery";
const PIT: &str = "2024-01-15";
const END: &str = "2024-01-20";
const LATE: &str = "2024-01-21";
const NOW: &str = "2024-02-01T00:00:00Z";

fn add_study(store: &FactorService, name: &str) {
    let segments = [
        StudySegmentInput {
            name: "screen".into(),
            start_date: "2024-01-03".into(),
            end_date: Some(END.into()),
        },
        StudySegmentInput {
            name: "combine".into(),
            start_date: LATE.into(),
            end_date: Some("2024-01-25".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 2),
    ];
    let mut input = study_input(name, &segments, &phases);
    input.ignore_discovery_watermark = true;
    input.min_list_days = 0;
    input.neutralize = "none";
    store.create_study(input).unwrap();
}

fn unseeded() -> (Fixture, DataEngine) {
    let f = Fixture::empty();
    let data = curation_market(&f);
    add_study(&f.store, STUDY);
    let arena = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "late",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-03",
            end_date: LATE,
            ..Default::default()
        })
        .unwrap();
    let manual = |date: &str| FactorCreateOrigin::Manual {
        watermark: Some(date.parse().unwrap()),
    };
    let mined = FactorCreateOrigin::Mined {
        source: MinedFactorSource::Gp,
        source_model: None,
        arena_id: arena.id,
    };
    for (expr, origin) in [
        ("close", manual("2024-01-19")),
        ("open", manual(END)),
        ("volume", mined),
        ("low", FactorCreateOrigin::Manual { watermark: None }),
    ] {
        let checked =
            qsuite_factor::compile_expr(MarketDomain::CnA, &format!("[steps]\noutput='{expr}'"))
                .unwrap();
        f.store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin,
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap();
    }
    (f, data)
}

fn seeded() -> (Fixture, DataEngine) {
    let (f, mut data) = unseeded();
    let report = f
        .store
        .seed_study(
            Some(STUDY),
            &mut data,
            Some(&ComputePool::new(2)),
            &StudySeedOptions { auto_curate: false },
        )
        .unwrap();
    assert_eq!(report.synced_factor_ids, [1, 2, 3, 4]);
    (f, data)
}

fn tighten(store: &FactorService) {
    let study = store
        .update_study(
            STUDY,
            UpdateStudyInput {
                ignore_discovery_watermark: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!study.ignore_discovery_watermark);
    assert!(study.segments[1].unlocked_at.is_none());
}

fn create(store: &FactorService, input: Value) -> Result<StudyFactorSetDetail, FactorServiceError> {
    store.create_study_factor_set(Some(STUDY), &serde_json::from_value(input).unwrap())
}

fn sorted(mut members: Vec<i64>) -> Vec<i64> {
    members.sort_unstable();
    members
}

fn claim(store: &FactorService, data: &DataEngine, set: &StudyFactorSetDetail) -> i64 {
    let task = set.set.build_task_id.unwrap();
    let snapshot = data.verify_pinned_manifest().unwrap();
    let cursor = json!({
        "set_id": set.set.id,
        "segment": 1,
        "spec": serde_json::to_string(&set.set.spec).unwrap()
    });
    store
        .write_tx(|tx| {
            let row = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            assert_eq!(row.task_id, task);
            TaskStore::bind_task_snapshot_in(
                tx,
                task,
                row.run_epoch,
                snapshot.as_str(),
                &cursor.to_string(),
                NOW,
            )?;
            Ok(())
        })
        .unwrap();
    task
}

fn counts(db: &Connection) -> (i64, i64, i64, i64) {
    db.query_row(
        "SELECT (SELECT count(*) FROM study_factor_sets),
        (SELECT count(*) FROM study_factor_set_items),(SELECT count(*) FROM tasks),
        (SELECT count(*) FROM factor_evals)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )
    .unwrap()
}

#[test]
fn shared_pool_tightens_without_rewriting_saved_sets_or_null_rules() {
    let (f, _) = seeded();
    let store = &f.store;
    let old = create(store, json!({"name":"old","factor_ids":[1,3]})).unwrap();
    let other = create(store, json!({"name":"second","factor_ids":[2,3]})).unwrap();
    tighten(store);
    let db = Connection::open(store.path()).unwrap();
    let before = counts(&db);
    for ids in [vec![3], vec![2, 3]] {
        for spec in [
            json!({}),
            json!({"max_discovery_end_date":END}),
            json!({"max_factors":2,"field_group_quotas":{"ohlcv":{"max":2}}}),
        ] {
            let err =
                create(store, json!({"name":"bad","factor_ids":ids,"spec":spec})).unwrap_err();
            assert!(matches!(err, FactorServiceError::InvalidInput(msg) if msg.contains("#3")));
        }
    }
    for spec in [
        json!({"include_ids":[3]}),
        json!({"eval_end":PIT,"include_ids":[3]}),
        json!({"eval_end":PIT,"max_discovery_end_date":LATE}),
    ] {
        assert!(matches!(
            create(store, json!({"name":"invalid","spec":spec})),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    assert_eq!(counts(&db), before);
    let preview = |spec: Value| {
        let result = store
            .preview_study_factor_set(Some(STUDY), &serde_json::from_value(spec).unwrap())
            .unwrap();
        sorted(result.items.into_iter().map(|x| x.factor_id).collect())
    };
    assert_eq!(preview(json!({})), [1, 2, 4]);
    assert_eq!(preview(json!({"max_discovery_end_date":END})), [1, 2]);
    assert_eq!(preview(json!({"max_discovery_end_date":"2024-01-19"})), [1]);
    let hand = create(
        store,
        json!({
            "name": "legal", "factor_ids": [2, 1, 2],
            "spec": {
                "max_factors": 2, "max_discovery_end_date": END,
                "field_group_quotas": {"ohlcv": {"min": 2, "max": 2}}
            }
        }),
    )
    .unwrap();
    assert_eq!(sorted(hand.factor_ids), [1, 2]);
    assert!(hand.quota_shortfalls.is_empty());
    let automatic = create(store, json!({"name":"auto"})).unwrap();
    assert_eq!(sorted(automatic.factor_ids), [1, 2, 4]);
    let derived = create(
        store,
        json!({
            "name": "derived",
            "spec": {
                "eval_end": PIT, "parent_set_id": old.set.id,
                "secondary_set_id": other.set.id, "combine_op": "union"
            }
        }),
    )
    .unwrap();
    let plan = store
        .prepare_factor_set_build(derived.set.build_task_id.unwrap())
        .unwrap();
    assert_eq!(
        plan.candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let reopened = FactorService::open_pool_default(store.path()).unwrap();
    assert_eq!(
        sorted(
            reopened
                .get_study_factor_set(Some(STUDY), old.set.id)
                .unwrap()
                .factor_ids
        ),
        [1, 3]
    );
    assert_eq!(
        reopened
            .list_study_factor_sets(old.set.study_id)
            .unwrap()
            .len(),
        5
    );
    let next = store.advance_study(STUDY).unwrap();
    assert_eq!(next.current_segment_seq, 2);
    assert!(next.segments[1].unlocked_at.is_some());
    assert_eq!(preview(json!({})), [1, 2, 3, 4]);
    assert!(matches!(
        store.prepare_factor_set_build(plan.task_id),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn frozen_inputs_block_resume_and_commit_even_when_the_late_member_would_lose() {
    let (f, data) = seeded();
    let store = &f.store;
    let created = create(
        store,
        json!({"name":"frozen","spec":{"eval_end":PIT,"max_factors":1}}),
    )
    .unwrap();
    let task = claim(store, &data, &created);
    let plan = store.prepare_factor_set_build(task).unwrap();
    assert_eq!(plan.candidates.len(), 4);
    tighten(store);
    let db = Connection::open(store.path()).unwrap();
    let before = counts(&db);
    let reopened = FactorService::open_pool_default(store.path()).unwrap();
    assert!(matches!(
        reopened.prepare_factor_set_build(task),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    let commit = |epoch| {
        store.complete_factor_set_build(
            task,
            epoch,
            plan.study.id,
            1,
            plan.set_id,
            &[(1, 0)],
            Some("unused"),
            &[],
        )
    };
    assert!(!commit(plan.run_epoch + 1).unwrap());
    assert!(matches!(
        commit(plan.run_epoch),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert_eq!(counts(&db), before);
    let frozen: Vec<i64> = db
        .prepare("SELECT factor_id FROM study_factor_set_inputs WHERE task_id=? ORDER BY seq")
        .unwrap()
        .query_map([task], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(frozen, [1, 2, 3, 4]);
}

#[test]
fn pit_rechecks_before_dispatch_and_inside_publication() {
    for before_dispatch in [true, false] {
        let (f, mut data) = seeded();
        let store = &f.store;
        let created = create(store, json!({"name":"running","spec":{"eval_end":PIT}})).unwrap();
        let task = claim(store, &data, &created);
        let db = Connection::open(store.path()).unwrap();
        let before = counts(&db);
        let mut changed = false;
        let outcome = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |backend| {
            store.execute_study_factor_set_build_with_backend(
                task,
                backend,
                None,
                &mut |_, done, total| {
                    if !changed && done == if before_dispatch { 0 } else { total } {
                        tighten(store);
                        changed = true;
                    }
                    Ok(())
                },
            )
        });
        assert!(changed);
        assert!(
            matches!(outcome, Err(FactorServiceError::StudyBoundaryViolation(msg)) if msg.contains("#3"))
        );
        let after = counts(&db);
        assert_eq!(after.1, 0);
        // Completed work can populate the global eval cache. Neither run may
        // publish a study member or attach an evaluation to the current segment.
        assert_eq!(after.3 - before.3, if before_dispatch { 0 } else { 4 });
        let saved: (i64, Option<String>, i64) = db
            .query_row(
                "SELECT factor_count, eval_config_hash, (SELECT count(*) FROM study_segment_evals)
             FROM study_factor_sets WHERE id=?",
                [created.set.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(saved, (0, None, 4));
    }
}

#[test]
fn tightening_after_pit_scoring_stops_both_orthogonal_builds() {
    for exact in [false, true] {
        let (f, mut data) = seeded();
        let store = &f.store;
        let created = create(
            store,
            json!({
                "name": "orthogonal",
                "spec": {"eval_end": PIT, "max_abs_rank_corr": 0.95, "exact_orthogonal": exact}
            }),
        )
        .unwrap();
        let task = claim(store, &data, &created);
        let mut switched = false;
        let outcome = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |backend| {
            store.execute_study_factor_set_build_with_backend(
                task,
                backend,
                None,
                &mut |stage, done, _| {
                    assert!(!switched, "unexpected work after tightening at {stage}");
                    if stage == "正交去重" {
                        assert_eq!(done, 0);
                        tighten(store);
                        switched = true;
                    }
                    Ok(())
                },
            )
        });
        assert!(switched);
        assert!(matches!(
            outcome,
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert_eq!(counts(&Connection::open(store.path()).unwrap()).1, 0);
    }
}

#[test]
fn same_segment_pit_allows_later_discovery_but_rejects_out_of_bounds_results() {
    let (f, mut data) = seeded();
    let store = &f.store;
    let created = create(
        store,
        json!({"name":"bounded","spec":{"eval_end":PIT,"max_discovery_end_date":END}}),
    )
    .unwrap();
    let task = claim(store, &data, &created);
    let plan = store.prepare_factor_set_build(task).unwrap();
    tighten(store);
    store.check_factor_set_dispatch(&plan).unwrap();
    for invalid in [3, 4] {
        assert!(matches!(
            store.complete_factor_set_build(
                task,
                plan.run_epoch,
                plan.study.id,
                1,
                plan.set_id,
                &[(invalid, 0)],
                None,
                &[]
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
    }
    let built = store
        .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    assert_eq!(sorted(built.factor_ids), [1, 2]);
    let db = Connection::open(store.path()).unwrap();
    let rows: i64 = db
        .query_row(
            "SELECT count(*) FROM study_factor_sets s JOIN factor_evals v
         ON s.eval_config_hash=v.eval_config_hash
         WHERE s.id=? AND v.end_date=? AND v.factor_id IN (1,2)",
            rusqlite::params![plan.set_id, PIT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 2);
}

#[derive(Clone, Copy, PartialEq)]
enum Switch {
    BeforeDispatch,
    BeforeArchive,
    HotCache,
    BeforeCompletion,
}

struct SwitchingBackend<'a> {
    inner: &'a mut dyn KernelBackend,
    store: &'a FactorService,
    at: Switch,
    dispatched: Vec<i64>,
}

impl KernelBackend for SwitchingBackend<'_> {
    fn report_supply(&mut self, kind: ComputeKind, units: usize, _: usize) {
        if self.at == Switch::BeforeDispatch && kind == ComputeKind::EvalSeeds && units > 0 {
            tighten(self.store);
        }
    }

    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::EvalSeeds(batch) = &req {
            self.dispatched
                .extend(batch.items.iter().map(|i| i.factor_id));
        }
        let response = self.inner.execute_request(req, stop)?;
        if self.at == Switch::BeforeArchive
            && matches!(response, ComputeResponse::SeedsEvaluated(_))
        {
            tighten(self.store);
        }
        Ok(response)
    }
}

fn sync_counts(db: &Connection, study_id: i64) -> [i64; 5] {
    db.query_row(
        "SELECT (SELECT count(*) FROM study_factors WHERE study_id=?1),
                (SELECT count(*) FROM study_segment_evals WHERE study_id=?1),
                (SELECT count(*) FROM study_seed_run_items i JOIN study_seed_runs r
                    ON r.task_id=i.run_id WHERE r.study_id=?1),
                (SELECT count(*) FROM factor_evals),
                (SELECT count(*) FROM factor_fingerprints)",
        [study_id],
        |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?]),
    )
    .unwrap()
}

#[test]
fn sync_rechecks_frozen_inputs_before_compute_archive_cache_binding_and_completion() {
    for at in [
        Switch::BeforeDispatch,
        Switch::BeforeArchive,
        Switch::HotCache,
        Switch::BeforeCompletion,
    ] {
        let (f, mut data) = unseeded();
        let store = &f.store;
        let pool = ComputePool::new(2);
        let opts = StudySeedOptions { auto_curate: false };
        if at == Switch::HotCache {
            add_study(store, "warm");
            let warm = store
                .seed_study(Some("warm"), &mut data, Some(&pool), &opts)
                .unwrap();
            assert_eq!(warm.synced_count, 4);
        }
        let run = store.create_study_seed_run(Some(STUDY), &opts).unwrap();
        let db = Connection::open(store.path()).unwrap();
        let before = sync_counts(&db, run.study_id);
        // The hot path has no compute callback. Inject the switch at the stage
        // transition, or just after committing the last valid batch.
        let event = match at {
            Switch::HotCache => Some("stage ON tasks WHEN NEW.stage='evaluating'"),
            Switch::BeforeCompletion => Some("progress_done ON tasks WHEN NEW.progress_done=4"),
            _ => None,
        };
        if let Some(event) = event {
            db.execute_batch(&format!(
                "CREATE TRIGGER tighten_sync AFTER UPDATE OF {event} AND NEW.task_id={}
                 BEGIN UPDATE studies SET ignore_discovery_watermark=0 WHERE id={}; END;",
                run.id, run.study_id,
            ))
            .unwrap();
        }
        let mut dispatched = Vec::new();
        let outcome = KernelSession::with_local_cache(&mut data, &pool, |inner| {
            let mut backend = SwitchingBackend {
                inner,
                store,
                at,
                dispatched: vec![],
            };
            let outcome = store.execute_study_seed_run_with_backend(run.id, &mut backend, None);
            dispatched = backend.dispatched;
            outcome
        });
        assert!(
            matches!(outcome, Err(FactorServiceError::StudyBoundaryViolation(msg)) if msg.contains("#3"))
        );
        if matches!(at, Switch::BeforeDispatch | Switch::HotCache) {
            assert!(dispatched.is_empty());
        } else {
            assert_eq!(dispatched, [1, 2, 3, 4]);
        }
        let after = sync_counts(&db, run.study_id);
        if at == Switch::BeforeCompletion {
            assert_eq!(after, [4; 5]);
        } else {
            assert_eq!(after, before);
        }
        let frozen = || {
            db.query_row(
                "SELECT candidate_ids_json,end_date FROM study_seed_inputs WHERE task_id=?",
                [run.id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .unwrap()
        };
        assert_eq!(frozen(), ("[1,2,3,4]".into(), END.into()));
        let failed = store
            .record_study_seed_run_failure(run.id, "boundary", true)
            .unwrap();
        assert_eq!(failed.status, StudySeedRunStatus::Failed);
        let reopened = FactorService::open_pool_default(store.path()).unwrap();
        let queued = reopened.retry_study_seed_run(run.id).unwrap();
        assert_eq!(queued.status, StudySeedRunStatus::Queued);
        assert!(matches!(
            reopened.execute_study_seed_run(run.id, &mut data, Some(&pool), None),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert_eq!(sync_counts(&db, run.study_id), after);
        assert_eq!(frozen(), ("[1,2,3,4]".into(), END.into()));
    }
}

#[test]
fn pit_reply_after_tightening_does_not_archive_or_publish() {
    let (f, mut data) = seeded();
    let store = &f.store;
    let set = create(
        store,
        json!({"name":"inflight","spec":{"eval_end":PIT,"max_abs_rank_corr":0.95}}),
    )
    .unwrap();
    let task = claim(store, &data, &set);
    let db = Connection::open(store.path()).unwrap();
    let before = sync_counts(&db, set.set.study_id);
    let result = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
        let mut backend = SwitchingBackend {
            inner,
            store,
            at: Switch::BeforeArchive,
            dispatched: vec![],
        };
        let result = store.execute_study_factor_set_build_with_backend(
            task,
            &mut backend,
            None,
            &mut |_, _, _| Ok(()),
        );
        assert_eq!(backend.dispatched, [1, 2, 3, 4]);
        result
    });
    assert!(matches!(
        result,
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert_eq!(sync_counts(&db, set.set.study_id), before);
    assert_eq!(counts(&db).1, 0);
}
