use super::*;
use qsuite_core::{Decimal, IndexConstituent, IndexWeight, SecurityInfo, TradeDate};
use qsuite_storage::tasks::TaskStatus;

const LARGE: &str = "000906.SH";
const SMALL: &str = "000852.SH";

#[test]
fn omitted_or_null_scope_keeps_legacy_spec_and_bad_scopes_do_not_queue() {
    let (f, _) = seeded();
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let before = counts(&db);
    let legacy: FactorSetFilterSpec = serde_json::from_value(json!({"eval_end": PIT})).unwrap();
    let explicit: FactorSetFilterSpec =
        serde_json::from_value(json!({"eval_end": PIT, "scope_universe":null})).unwrap();
    assert_eq!(legacy, explicit);
    assert!(
        !serde_json::to_value(explicit)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("scope_universe")
    );
    let bad = |err: FactorServiceError| {
        assert!(
            matches!(err, FactorServiceError::InvalidInput(ref msg) if msg.contains("scope_universe")),
            "{err}"
        );
    };
    for value in [
        "",
        "all-stock",
        "all-etf",
        "600001.SH",
        "000001.SH",
        "BTC-USDT",
    ] {
        bad(create(
            store,
            json!({"name":"invalid","spec":{"eval_end":PIT,"scope_universe":value}}),
        )
        .unwrap_err());
    }
    let spec = json!({"scope_universe":LARGE});
    bad(create(store, json!({"name":"static","spec":spec})).unwrap_err());
    bad(create(store, json!({"name":"fixed","spec":spec,"factor_ids":[1]})).unwrap_err());
    bad(store
        .preview_study_factor_set(Some(STUDY), &serde_json::from_value(spec).unwrap())
        .unwrap_err());
    assert_eq!(counts(&db), before);
    let mut study = store.resolve_study(Some(STUDY)).unwrap();
    for (market, universe) in [("cn_a", "all-etf"), ("cn_a", LARGE), ("crypto", "BTC-USDT")] {
        study.market = market.into();
        study.universe = universe.into();
        bad(FactorService::validate_scope_universe(&study, Some(LARGE)).unwrap_err());
        assert_eq!(
            FactorService::validate_scope_universe(&study, None).unwrap(),
            None
        );
    }
}

fn scoped_study(large_exit: Option<usize>) -> (Fixture, DataEngine, Vec<TradeDate>) {
    let f = Fixture::empty();
    let start: TradeDate = "2023-01-30".parse().unwrap();
    let dates: Vec<_> = (0..180)
        .map(|i| {
            TradeDate::from_days_since_epoch(start.days_since_epoch() + i + 2 * (i / 5)).unwrap()
        })
        .collect();
    drop(build_style_market(&f.dir, 48, &dates));
    let market = qsuite_store::DataStore::new(f.dir.join("market"));
    let listings = [SMALL, "000905.SH", LARGE]
        .map(|code| SecurityInfo::index(code.parse().unwrap(), code, dates[0], None).unwrap());
    let mut members = Vec::new();
    // CSI 800 is the union of both source indices. CSI 1000 uses the
    // previous month-end weight snapshot, effective on February 1.
    for (scope, stocks) in [("000300.SH", 0..10), ("000905.SH", 10..20)] {
        let index = scope.parse().unwrap();
        for col in stocks {
            let id = format!("600{col:03}.SH").parse().unwrap();
            members.push(
                IndexConstituent::new(index, id, dates[0], large_exit.map(|i| dates[i])).unwrap(),
            );
        }
    }
    market
        .publish_index_snapshot(None, &listings, &[], &members)
        .unwrap();
    let weights = (20..48)
        .map(|col| IndexWeight {
            index_id: SMALL.parse().unwrap(),
            security_id: format!("600{col:03}.SH").parse().unwrap(),
            trade_date: dates[1],
            weight: if col == 20 {
                Decimal::new(55, 3)
            } else {
                Decimal::new(35, 3)
            },
        })
        .collect::<Vec<_>>();
    market.publish_index_weight(&weights).unwrap();
    let segments = [
        StudySegmentInput {
            name: "screen".into(),
            start_date: dates[50].to_string(),
            end_date: Some(dates[119].to_string()),
        },
        StudySegmentInput {
            name: "holdout".into(),
            start_date: dates[120].to_string(),
            end_date: Some(dates[179].to_string()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut input = study_input(STUDY, &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    input.ignore_discovery_watermark = true;
    input.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = f.store.create_study(input).unwrap();
    for expr in ["close / open - 1", "volume", "cs_rank(amount)"] {
        create_manual_in_study(
            &f.store,
            study.id,
            None,
            &format!("[steps]\noutput='{expr}'"),
        );
    }
    let db = Connection::open(f.store.path()).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE study_factors SET status='evaluated' WHERE study_id=?",
            [study.id]
        )
        .unwrap(),
        3
    );
    (f, DataEngine::new(market), dates)
}

fn build(
    store: &FactorService,
    data: &mut DataEngine,
    name: &str,
    spec: Value,
) -> StudyFactorSetDetail {
    let queued = create(store, json!({"name":name,"spec":spec})).unwrap();
    let task = claim(store, data, &queued);
    let detail = store
        .execute_study_factor_set_build(task, data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    assert!(!detail.factor_ids.is_empty(), "{name}");
    store
        .write_tx(|tx| {
            let row = TaskStore::get_task_in(tx, task)?.unwrap();
            if row.status == TaskStatus::Running {
                TaskStore::transition_task_state_in(
                    tx,
                    task,
                    row.state_version,
                    TaskStatus::Completed,
                    NOW,
                )?;
            } else {
                assert_eq!(row.status, TaskStatus::Completed);
            }
            Ok(())
        })
        .unwrap();
    store
        .get_study_factor_set(Some(STUDY), detail.set.id)
        .unwrap()
}

#[test]
fn pit_scopes_reuse_only_matching_fingerprints_and_keep_the_study_anchor() {
    let (f, mut data, dates) = scoped_study(None);
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let parent = build(store, &mut data, "parent", json!({"eval_end":dates[119]}));
    let before: i64 = db
        .query_row("SELECT count(*) FROM study_segment_evals", [], |r| r.get(0))
        .unwrap();
    let spec = |scope: &str, exact: bool| {
        json!({
            "scope_universe":scope, "parent_set_id":parent.set.id, "eval_start":dates[50],
            "max_abs_rank_corr":0.99, "exact_orthogonal":exact
        })
    };
    let large = build(store, &mut data, "large", spec(LARGE, false));
    assert!(large.items.iter().all(|i| i.has_fingerprint));
    let small = build(store, &mut data, "small", spec(SMALL, true));
    assert!(small.items.iter().all(|i| !i.has_fingerprint));
    let counts_before = counts(&db).3;
    let warm = build(store, &mut data, "warm", spec(LARGE, false));
    assert_eq!(warm.items, large.items);
    assert_eq!(counts(&db).3, counts_before);
    let mut samples = db.prepare("SELECT universe, count(DISTINCT eval_config_hash), min(avg_pool_count), max(avg_pool_count) FROM factor_evals GROUP BY universe ORDER BY universe").unwrap();
    let samples = samples
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, f64>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        samples,
        [
            ("all-stock".into(), 1, 48., 48.),
            (format!("all-stock&{SMALL}"), 1, 28., 28.),
            (format!("all-stock&{LARGE}"), 1, 20., 20.),
        ]
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM study_segment_evals", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        before
    );
}

#[test]
fn rolling_scope_survives_hot_windows_slice_readback_and_holdout_extension() {
    let (f, mut data, _) = scoped_study(None);
    let store = &f.store;
    let rule = |scope: &str| {
        json!({
            "scope_universe":scope, "max_abs_rank_corr":0.95, "max_factors":2,
            "rolling":{"step_bars":20, "window_bars":40, "eval_horizon":1, "head_quantile":0.2, "auto_import_global":false}
        })
    };
    let large = build(store, &mut data, "large", rule(LARGE));
    let small = build(store, &mut data, "small", rule(SMALL));
    let warm = build(store, &mut data, "warm", rule(LARGE));
    assert!(large.slices.len() >= 2);
    assert_eq!(large.slices.len(), small.slices.len());
    assert_eq!(large.slices.len(), warm.slices.len());
    for ((a, b), c) in large.slices.iter().zip(&small.slices).zip(&warm.slices) {
        assert_eq!(a.window_start, b.window_start);
        assert_ne!(a.eval_config_hash, b.eval_config_hash);
        assert_eq!(a.eval_config_hash, c.eval_config_hash);
        assert_eq!(a.factor_ids, c.factor_ids);
        let detail = store
            .get_study_factor_set_slice(Some(STUDY), large.set.id, a.slice_seq)
            .unwrap();
        assert_eq!(detail.scope_universe.as_deref(), Some(LARGE));
        assert_eq!(detail.items.len(), a.factor_ids.len());
    }
    let db = Connection::open(store.path()).unwrap();
    store.advance_study(STUDY).unwrap();
    for (set, scope) in [(&large, LARGE), (&small, SMALL)] {
        let slices = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |backend| {
            crate::factor_sets::extend_rolling_factor_set_slices(
                store,
                set.set.study_id,
                set.set.id,
                2,
                backend,
                None,
            )
        })
        .unwrap();
        assert_eq!(&slices[..set.slices.len()], &set.slices);
        assert!(slices.iter().any(|s| s.segment_seq == 2));
        for slice in slices {
            let universe: String = db
                .query_row(
                    "SELECT universe FROM factor_evals WHERE eval_config_hash=? LIMIT 1",
                    [&slice.eval_config_hash],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(universe, format!("all-stock&{scope}"));
        }
    }
    assert_fk(&db);
}

#[test]
fn rolling_checks_constituents_only_on_observation_dates_and_does_not_fall_back() {
    let (f, mut data, dates) = scoped_study(Some(110));
    let spec = |step: usize| {
        json!({
            "scope_universe":LARGE, "max_factors":2,
            "rolling":{"step_bars":step, "window_bars":40, "eval_horizon":1, "head_quantile":0.2, "auto_import_global":false}
        })
    };
    // This schedule's last effective day is day 110. Its observation window
    // ends before the index goes out of coverage, while the segment ends at 119.
    let valid = build(&f.store, &mut data, "covered", spec(20));
    assert_eq!(
        valid.slices.last().unwrap().effective_date,
        dates[110].to_string()
    );

    // A later rebalance needs the uncovered date and must fail explicitly.
    let queued = create(&f.store, json!({"name":"missing","spec":spec(22)})).unwrap();
    let task = claim(&f.store, &data, &queued);
    let error = f
        .store
        .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(LARGE) && error.contains(&dates[110].to_string()),
        "{error}"
    );
    assert!(
        f.store
            .load_factor_set_slices(queued.set.id)
            .unwrap()
            .is_empty()
    );
}
