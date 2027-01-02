use super::*;

fn slice(seq: usize, segment: i32, hash: &str, ids: &[i64]) -> FactorSetSliceRecord {
    let year = 2024 + segment;
    let month = seq + 1;
    FactorSetSliceRecord {
        cne5: None,
        set_id: 0,
        segment_seq: segment,
        slice_seq: seq,
        window_start: format!("{year}-01-01"),
        window_end: format!("{year}-{month:02}-20"),
        effective_date: format!("{year}-{month:02}-28"),
        eval_config_hash: hash.into(),
        factor_ids: ids.to_vec(),
        field_group_counts: Default::default(),
        quota_shortfalls: vec![],
        replaced_count: 0,
        jaccard_prev: None,
        created_at: String::new(),
    }
}

fn build(
    store: &FactorService,
    db: &Connection,
    name: &str,
    first: &FactorSetSliceRecord,
    build_hash: &str,
) -> i64 {
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: name.into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 10,
                        window_bars: 40,
                        eval_horizon: 5,
                        head_quantile: 0.05,
                        auto_import_global: true,
                        max_replacements: None,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
                factor_ids: None,
            },
        )
        .unwrap();
    let task = created.set.build_task_id.unwrap();
    let set = created.set.id;
    let plan = store.prepare_factor_set_build(task).unwrap();
    db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [task])
        .unwrap();
    assert!(
        store
            .complete_rolling_factor_set_build(
                task,
                plan.run_epoch,
                plan.study.id,
                1,
                set,
                std::slice::from_ref(first),
                Some(build_hash),
            )
            .unwrap()
    );
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [task],
    )
    .unwrap();
    set
}

fn save(
    store: &FactorService,
    slice: &FactorSetSliceRecord,
    id: i64,
    ir: Option<f64>,
    fitness: f64,
) {
    let mut eval = report(&store.get_factor(&id.to_string()).unwrap(), "all-stock");
    eval.eval_config_hash.clone_from(&slice.eval_config_hash);
    eval.config.start_date = slice.window_start.parse().unwrap();
    eval.config.end_date = slice.window_end.parse().unwrap();
    eval.config.data_latest_date = eval.config.end_date;
    eval.portfolio.ir = ir;
    eval.portfolio.fitness = Some(fitness);
    eval.rank_ic.mean = ir;
    store
        .upsert_window_evals_and_fingerprints(&[(id, &eval)], &[])
        .unwrap();
}

fn stored_hash(db: &Connection, set: i64) -> Option<String> {
    db.query_row(
        "SELECT eval_config_hash FROM study_factor_sets WHERE id=?",
        [set],
        |r| r.get(0),
    )
    .unwrap()
}

fn assert_window(
    store: &FactorService,
    set: i64,
    seq: usize,
    order: &[i64],
) -> StudyFactorSetDetail {
    let detail = store.get_study_factor_set(None, set).unwrap();
    let window = store.get_study_factor_set_slice(None, set, seq).unwrap();
    assert_eq!(detail.set.status, FactorSetStatus::Ready);
    assert_eq!(detail.slices.last(), Some(&window.slice));
    assert_eq!(detail.quota_shortfalls, window.slice.quota_shortfalls);
    assert_eq!(detail.factor_ids, order);
    for (id, item) in order.iter().zip(&detail.items) {
        let expected = window
            .items
            .iter()
            .chain(&window.dropped_items)
            .find(|row| row.factor_id == *id)
            .unwrap();
        assert_eq!(item, expected, "factor #{id} at slice #{seq}");
    }
    let page = store
        .list_study_factor_sets_page(detail.set.study_id, None, None, 10, 0)
        .unwrap();
    assert_eq!(
        page.items.iter().find(|row| row.id == set),
        Some(&detail.set)
    );
    detail
}

#[test]
fn union_tracks_published_slices_across_appends_and_reopens_stale_sets() {
    let f = Fixture::empty();
    let store = &f.store;
    let mut segments = test_segments().to_vec();
    segments[1].end_date = Some("2026-12-31".into());
    segments.push(StudySegmentInput {
        name: "holdout".into(),
        start_date: "2027-01-01".into(),
        end_date: None,
    });
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 2),
        binding(PhaseKind::HoldoutAudit, 3),
    ];
    let mut input = study_input("roll", &segments, &phases);
    input.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = store.create_study(input).unwrap();
    let db = Connection::open(store.path()).unwrap();
    let [a, b, c] =
        ["open", "volume", "low"].map(|expr| expression(store, expr, FactorSource::Manual));
    let first = slice(0, 1, "initial", &[a, b]);
    save(store, &first, a, Some(1.0), 2.0);
    save(store, &first, b, Some(3.0), 1.0);
    let set = build(store, &db, "primary", &first, "initial");
    let initial = assert_window(store, set, 0, &[a, b]);
    assert_eq!(stored_hash(&db, set).as_deref(), Some("initial"));

    let other = slice(7, 1, "other", &[a]);
    save(store, &other, a, Some(99.0), 99.0);
    let peer = build(store, &db, "peer", &other, "other");
    store.advance_study("roll").unwrap();
    let next = slice(1, 2, "next", &[a, c]);
    save(store, &next, a, Some(-1.0), -2.0);
    save(store, &next, c, Some(2.0), 3.0);
    store
        .append_rolling_factor_set_slices(study.id, set, 2, &[next])
        .unwrap();
    let once = assert_window(store, set, 1, &[c, a, b]);
    assert_eq!(stored_hash(&db, set).as_deref(), Some("next"));
    assert_eq!(once.set.mean_ir, Some(0.5));
    assert_eq!(once.items[2].ir, None);
    assert_eq!(once.items[2].fitness, None);
    assert_eq!(once.items[2].rank_ic_mean, None);

    store.advance_study("roll").unwrap();
    let middle = slice(2, 3, "middle", &[c, b]);
    let mut last = slice(3, 3, "last", &[a, b]);
    last.quota_shortfalls.push(FieldGroupQuotaShortfall {
        field_group: FieldGroup::Ohlcv,
        required_min: 3,
        actual_count: 2,
    });
    save(store, &last, a, Some(-4.0), 0.0);
    save(store, &last, b, Some(6.0), 5.0);
    save(store, &last, c, None, 2.0);
    // The final input element need not have the highest slice_seq.
    store
        .append_rolling_factor_set_slices(study.id, set, 3, &[last, middle])
        .unwrap();
    // Later reports without a committed slice must not fill a null or change rank.
    let future = slice(4, 3, "future", &[c]);
    save(store, &future, c, Some(100.0), 100.0);
    let final_detail = assert_window(store, set, 3, &[b, c, a]);
    assert_eq!(stored_hash(&db, set).as_deref(), Some("last"));
    assert_eq!(final_detail.items[1].ir, None);
    assert_eq!(final_detail.items[1].fitness, Some(2.0));
    assert_eq!(final_detail.set.mean_ir, Some(1.0));
    assert_eq!(final_detail.slices[..2], once.slices);
    assert_eq!(
        store
            .get_study_factor_set_slice(None, set, 0)
            .unwrap()
            .items[0]
            .ir,
        initial.items[0].ir
    );
    assert_eq!(assert_window(store, peer, 7, &[a]).items[0].ir, Some(99.0));

    // A ready pre-upgrade set may have a stale or missing projection. Reads never repair it in place.
    for old in [Some("initial"), None] {
        db.execute(
            "UPDATE study_factor_sets SET eval_config_hash=?1 WHERE id=?2",
            rusqlite::params![old, set],
        )
        .unwrap();
        let reopened = FactorService::open_pool_default(store.path()).unwrap();
        assert_eq!(assert_window(&reopened, set, 3, &[b, c, a]), final_detail);
        assert_eq!(stored_hash(&db, set).as_deref(), old);
    }
}

#[test]
fn failed_publication_leaves_the_previous_window_visible_until_retry() {
    let f = Fixture::empty();
    let store = &f.store;
    let study = seed_test_study(store, "retry", true);
    let mut db = Connection::open(store.path()).unwrap();
    let a = expression(store, "close", FactorSource::Manual);
    let b = expression(store, "open", FactorSource::Manual);
    let first = slice(0, 1, "first", &[a]);
    save(store, &first, a, Some(1.0), 1.0);
    let set = build(store, &db, "retry", &first, "first");
    store.advance_study("retry").unwrap();
    let before = assert_window(store, set, 0, &[a]);
    let next = slice(1, 2, "retry", &[b, a]);
    save(store, &next, a, Some(4.0), 4.0);
    save(store, &next, b, Some(5.0), 5.0);
    let tx = db.transaction().unwrap();
    tx.execute(
        "INSERT INTO study_factor_set_slices
            (set_id, segment_seq, slice_seq, window_start, window_end, effective_date,
             eval_config_hash, factor_ids_json, replaced_count, created_at)
         VALUES (?, 2, 1, '2026-01-01', '2026-02-20', '2026-02-28', 'retry', ?, 0, datetime('now'))",
        rusqlite::params![set, serde_json::to_string(&next.factor_ids).unwrap()],
    )
    .unwrap();
    assert_eq!(store.get_study_factor_set(None, set).unwrap(), before);
    tx.rollback().unwrap();

    db.execute_batch(
        "CREATE TRIGGER fail_publication AFTER UPDATE ON study_factor_sets
                      BEGIN SELECT RAISE(ABORT, 'injected publication failure'); END;",
    )
    .unwrap();
    let append =
        || store.append_rolling_factor_set_slices(study.id, set, 2, std::slice::from_ref(&next));
    assert!(
        append()
            .unwrap_err()
            .to_string()
            .contains("injected publication failure")
    );
    assert_eq!(stored_hash(&db, set).as_deref(), Some("first"));
    assert_eq!(
        store
            .append_rolling_factor_set_slices(study.id, set, 2, &[])
            .unwrap(),
        before.slices
    );
    assert_eq!(store.get_study_factor_set(None, set).unwrap(), before);
    db.execute_batch("DROP TRIGGER fail_publication").unwrap();
    assert_eq!(append().unwrap().len(), 2);
    assert!(matches!(append(), Err(FactorServiceError::InvalidInput(_))));
    assert_eq!(stored_hash(&db, set).as_deref(), Some("retry"));
    assert_window(store, set, 1, &[b, a]);
}

#[test]
fn empty_final_selection_does_not_reorder_gru_channels_or_supply_display_metrics() {
    let f = Fixture::new();
    let store = &f.store;
    let study = store.resolve_study(None).unwrap();
    let db = Connection::open(store.path()).unwrap();
    let [a, b] = ["open", "volume"].map(|expr| expression(store, expr, FactorSource::Manual));
    let published = slice(0, 1, "published", &[a, b]);
    let empty = slice(1, 1, "empty", &[]);
    save(store, &published, a, Some(2.0), 2.0);
    save(store, &published, b, Some(1.0), 1.0);
    save(store, &empty, a, Some(-4.0), -4.0);
    save(store, &empty, b, Some(-3.0), -3.0);
    let set = build(store, &db, "trailing-empty", &published, "empty");
    let detail = assert_window(store, set, 0, &[a, b]);
    assert_eq!(detail.set.mean_ir, Some(1.5));
    let channels = FactorService::gru_inputs_in(&db, &study, set).unwrap();
    assert_eq!(
        channels.iter().map(|f| f.id).collect::<Vec<_>>(),
        [Some(b), Some(a)]
    );
    let other = seed_test_study(store, "other", false);
    assert!(matches!(
        FactorService::gru_inputs_in(&db, &other, set),
        Err(FactorServiceError::NotFound(_))
    ));
}
