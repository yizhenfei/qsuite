use super::*;
use serde_json::json;

fn bind(store: FactorService, input: &Cne5Archive) -> FactorService {
    store.with_cne5_window(Cne5Window {
        study_id: input.study_id,
        segment: input.segment_seq,
        ret_kind: input.ret_kind,
        spec_hash: input.cne5_spec_hash.clone(),
        end: input.end_date,
    })
}

#[test]
fn upgrade_preserves_archived_diagnostics_and_uses_covering_index() {
    let (dir, _store, input) = fixture();
    let path = dir.0.join("before.db");
    let mut db = FactorService::open_at_version(&path, 47).unwrap();
    seed(&db);
    let tx = db.transaction().unwrap();
    FactorService::archive_factor_cne5_in(&tx, 7, &input).unwrap();
    tx.commit().unwrap();
    drop(db);
    let upgraded = FactorService::open_pool_default(&path).unwrap();
    let entry = get(&upgraded, &input).unwrap().unwrap();
    assert_eq!(entry.summary, input.summary);
    assert_eq!(entry.daily_blob_sha256, input.daily_blob_sha256);
    let db = upgraded.initialized_reader().unwrap();
    let plan: String = db.query_row(
        "EXPLAIN QUERY PLAN SELECT window_hash,r2_total_mean,r2_style_mean,pure_rank_ic_ann_ir_5d,ic_retention_5d
         FROM factor_cne5_evals WHERE cne5_spec_hash=?1 AND cne5_spec_version=?2 AND factor_id=?3",
        params![input.cne5_spec_hash, SPEC_VERSION, 7],|r|r.get(3)
    ).unwrap();
    assert!(
        plan.contains("COVERING INDEX idx_factor_cne5_spec_factor"),
        "{plan}"
    );
    for table in ["study_factor_sets", "study_factor_set_slices"] {
        let cols: i64 = db
            .query_row(
                "SELECT count(*) FROM pragma_table_info(?) WHERE name='cne5_json' AND [notnull]=0",
                [table],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cols, 1);
    }
}

#[test]
fn expression_fast_path_matches_existing_window_hash_and_detects_stale_sources() {
    let (_dir, store, input) = fixture();
    save(&store, &input).unwrap();
    let study = store.resolve_study(Some("1")).unwrap();
    let segment = study.segment(1).unwrap();
    let db = store.initialized_reader().unwrap();
    let resolved = load_inputs(&db, &study, 1, 7, Some(input.end_date)).unwrap();
    drop(db);
    let legacy = serde_json::to_vec(&(
        "factor_cne5_window_v1",
        SPEC_VERSION,
        study.id,
        1,
        &segment.start_date,
        &segment.end_date,
        (
            &study.universe,
            study.min_list_days,
            &study.benchmark,
            study.fee_bps.to_bits(),
            &study.neutralize,
            &study.exec_price,
            study.holdout_policy,
        ),
        serde_json::Value::Null,
        "expr",
        &resolved.source,
    ))
    .unwrap();
    assert_eq!(
        resolved.window_hash,
        format!("{:x}", Sha256::digest(legacy))
    );
    let request = ListFactorsQuery {
        study_id: Some(1),
        sort: FactorSortField::R2Total,
        ..Default::default()
    };
    assert!(matches!(
        store.list_factors_page(&request),
        Err(FactorServiceError::Conflict(_))
    ));
    let store = bind(store, &input);
    let page = store.list_factors_page(&request).unwrap();
    assert_eq!(page.items[0].cne5.unwrap().r2_total_mean, Some(0.5));
    assert_eq!(page.cne5_coverage.unwrap().candidate_count, 1);
    execute(
        &store,
        "UPDATE factors SET expr_toml=replace(expr_toml, 'close', 'open') WHERE id=7",
    );
    let Err(FactorServiceError::Cne5Pending(batch)) = store.list_factors_page(&request) else {
        panic!("a changed formula must request a fresh diagnostic")
    };
    assert_eq!(batch.factor_ids, vec![7]);
    assert_eq!(batch.missing_count, 1);
    execute(&store, "UPDATE studies SET status='completed' WHERE id=1");
    assert!(
        matches!(store.list_factors_page(&request),Err(FactorServiceError::Conflict(msg)) if msg.contains("read-only"))
    );
}

#[test]
fn strict_filter_shapes_and_rolling_identity() {
    let raw = r#"{"max_r2_total":0.5,"min_coverage":0.4,"min_pure_rank_ic_ann_ir_5d":-2.3,"min_abs_pure_rank_ic_ann_ir_5d":2.1,"max_r2_style":0.25}"#;
    let (research, filter) = serde_json::from_str::<ListFactorFilter>(raw)
        .unwrap()
        .split(None);
    let mut spec: FactorSetFilterSpec = serde_json::from_str(raw).unwrap();
    assert_eq!(spec.research, research);
    assert_eq!(spec.cne5, filter);
    let encoded = serde_json::to_value(&spec).unwrap();
    assert_eq!(encoded["max_r2_total"], 0.5);
    assert!(encoded.get("cne5").is_none());
    assert_eq!(
        serde_json::from_value::<FactorSetFilterSpec>(encoded)
            .unwrap()
            .cne5,
        filter
    );
    for bad in [
        r#"{"max_r2_total":1,"max_r2_total":0.8}"#,
        r#"{"max_r2_typo":1}"#,
    ] {
        assert!(serde_json::from_str::<ListFactorFilter>(bad).is_err());
        assert!(serde_json::from_str::<FactorSetFilterSpec>(bad).is_err());
    }
    let normalized = |s: &FactorSetFilterSpec| {
        serde_json::to_vec(&crate::store::lgbm::plan::effective_rule(s).unwrap()).unwrap()
    };
    spec.rolling = Some(
        serde_json::from_value(json!({"step_bars":20,"window_bars":120,"eval_horizon":5})).unwrap(),
    );
    let key = normalized(&spec);
    spec.cne5.cne5_ret_kind = Some(Cne5ReturnKind::O2o);
    assert_eq!(normalized(&spec), key);
    spec.cne5.cne5_ret_kind = Some(Cne5ReturnKind::C2c);
    assert_ne!(normalized(&spec), key);
    let plain: FactorSetFilterSpec =
        serde_json::from_value(json!({"rolling":spec.rolling})).unwrap();
    let unchanged = normalized(&plain);
    assert!(!String::from_utf8(unchanged).unwrap().contains("cne5"));
    assert_ne!(normalized(&plain), key);
}
