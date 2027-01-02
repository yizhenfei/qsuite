use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    store: FactorService,
    dir: PathBuf,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn fixture() -> Fixture {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "qsuite-arena-plan-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
    let db = Connection::open(store.path()).unwrap();
    db.execute_batch(
        r#"INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at,
                                ignore_discovery_watermark,holdout_policy)
             VALUES(1,'test','all-stock','000300.SH','none','open','now','now',1,'rolling_continuation');
           INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
             VALUES(1,1,'train','2024-01-01','2024-12-31','now'),(1,2,'holdout','2025-01-01','2025-06-30',NULL);
           INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES(1,'factor_combine',1);
           INSERT INTO study_factor_sets(id,study_id,name,source_kind,created_at,updated_at,factor_count)
             VALUES(10,1,'parent','manual','now','now',3);
           WITH members(id) AS (VALUES(1),(2),(3),(4))
           INSERT INTO factors(id,source,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,
                               discovery_end_date,created_at,updated_at)
              SELECT id,'manual','expr','[steps]
output="ts_mean(close, '||(id+5)||')"','hash-'||id,'canonical-'||id,'oriented-'||id,'2024-03-15','now','now'
              FROM members;
           INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
              VALUES(1,1,'accepted','manual','now','now'),(1,2,'evaluated','manual','now','now');"#,
    ).unwrap();
    // All three publications select identical columns. Only unselected candidates vary.
    for version in 1..=3 {
        db.execute(
            "INSERT INTO study_factor_set_arena_versions(set_id,version,segment_seq,options_json,created_at)
             VALUES(10,?1,1,'{\"source_arena_ids\":[6]}','now')",
            [version],
        ).unwrap();
        db.execute(
            "INSERT INTO study_factor_set_arena_members(set_id,version,factor_id,discovery_end_date,expr_hash)
             SELECT 10,?1,id,discovery_end_date,expr_hash FROM factors WHERE id IN (1,2,?2)",
            params![version, if version == 2 { 4 } else { 3 }],
        ).unwrap();
        let spec = serde_json::json!({
            "parent_set_id":10,"parent_snapshot_version":version,
            "rolling":{"step_bars":20,"window_bars":60,"eval_horizon":5,"auto_import_global":false}
        });
        db.execute(
            "INSERT INTO study_factor_sets(id,study_id,name,source_kind,parent_set_id,spec_json,created_at,updated_at,factor_count,eval_config_hash)
             VALUES(?1,1,'rolling-'||?1,'derived',10,?2,'now','now',2,'eval')",
            params![10+version, spec.to_string()],
        ).unwrap();
        db.execute(
            "INSERT INTO study_factor_set_slices(set_id,segment_seq,slice_seq,window_start,window_end,
                effective_date,eval_config_hash,factor_ids_json,created_at)
             VALUES(?1,1,0,'2024-05-01','2024-08-01','2024-08-12','eval','[1,2]','now')",
            [10+version],
        ).unwrap();
        db.execute(
            "INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(?1,1),(?1,2)",
            [10 + version],
        )
        .unwrap();
    }
    Fixture { store, dir }
}

fn request(set: i64, linear: bool) -> CreateStudyCombineRunInput {
    CreateStudyCombineRunInput {
        factor_set_id: Some(set),
        combine_config: CombineConfig {
            linear: linear.then(Default::default),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn effective_parent_members_drive_combine_and_gru_identity() {
    let f = fixture();
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let study = load_study(&db, Some(1)).unwrap();
    let gru = |id| store.gru_training_publication(1, id).unwrap().1.unwrap();
    assert_ne!(gru(11), gru(12));
    assert_eq!(gru(11), gru(13));
    assert_eq!(
        store.gru_training_publication(1, 10).unwrap(),
        (Vec::new(), None)
    );
    assert!(store.gru_training_publication(2, 11).is_err());
    for linear in [false, true] {
        let run = store
            .create_study_combine_run(Some("test"), &request(11, linear))
            .unwrap();
        let inputs = Inputs {
            study: &study,
            ids: &run.input_factor_ids,
            config: &run.combine_config,
            dates: None,
        };
        let restored = inputs.restore(&db, &run).unwrap();
        let Source::Rolling(plan) = restored.source else {
            panic!("missing frozen plan")
        };
        assert_eq!(plan.parent_ids.as_deref(), Some([1, 2, 3].as_slice()));
        assert_eq!(
            plan.spec.rolling.as_ref().unwrap().watermark_mode,
            Some(RollingWatermarkMode::SliceEnd)
        );
        assert_eq!(
            plan.parent_snapshot.as_ref().unwrap()[2].expr_hash,
            "hash-3"
        );
        assert!(matching_publication(&db, &study, &plan).unwrap().is_some());
        let mut changed = *plan;
        changed.parent_snapshot.as_mut().unwrap()[2].discovery_end_date = "2024-04-01".into();
        assert!(
            matching_publication(&db, &study, &changed)
                .unwrap()
                .is_none()
        );
        assert_ne!(
            inputs
                .resolve(Source::Rolling(Box::new(changed)), Conflict)
                .unwrap()
                .key,
            restored.key
        );
        store
            .create_study_combine_run(Some("test"), &request(12, linear))
            .unwrap();
        let error = store
            .dry_run_study_combine(Some("test"), &request(13, linear))
            .unwrap_err();
        assert!(matches!(error, Conflict(_)), "{error}");
    }
    let before = gru(13);
    db.execute(
        "UPDATE study_factor_sets SET spec_json=json_set(spec_json,'$.max_factors',2) WHERE id=13",
        [],
    )
    .unwrap();
    assert_ne!(before, gru(13));
    db.execute("UPDATE study_factor_set_arena_members SET discovery_end_date='2024-04-01' WHERE version=1 AND factor_id=3",[]).unwrap();
    assert_ne!(before, gru(11));
}

#[test]
fn offline_archives_cannot_merge_different_snapshots_by_worker_hash() {
    use qsuite_factor_types::combine::{CombineFactorMeta, CombineReport};

    let f = fixture();
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let study = load_study(&db, Some(1)).unwrap();
    let mut columns = FactorService::gru_inputs_in(&db, &study, 11).unwrap();
    let mut eval = crate::tests::report(&record(&db, 1, 1).unwrap(), &study.universe);
    eval.expr_hash = "same-worker-inputs".into();
    eval.config.start_date = "2024-01-01".parse().unwrap();
    eval.config.end_date = "2024-12-31".parse().unwrap();
    eval.config.data_latest_date = eval.config.end_date;
    eval.config.neutralize = qsuite_factor_types::eval::NeutralizeMode::None;
    let report = CombineReport {
        combo_hash: eval.expr_hash.clone(),
        factors: columns
            .iter()
            .map(|f| CombineFactorMeta {
                id: f.id,
                name: f.name.clone(),
                expr_hash: f.expr_hash.clone(),
                warmup_days: f.warmup_days,
            })
            .collect(),
        extra_factors: vec![],
        combine_config: Default::default(),
        eval,
        folds: vec![],
        fold_models: vec![],
        feature_importance: vec![],
        oos_predicted_cells: 0,
    };
    let archive = |set, inputs: &[LgbmInputFactorSnapshot]| {
        store.create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: None,
                description: None,
                base_factor_id: None,
                factor_set_id: Some(set),
                parent_ids: &[1, 2],
                train_min_list_days: study.min_list_days,
                input_factors: inputs,
                extra_factors: &[],
                model_blob_sha256: &"0".repeat(64),
                report: &report,
            },
        )
    };
    let first = archive(11, &columns).unwrap().0;
    let second = archive(12, &columns).unwrap().0;
    assert_ne!(first.expr_hash, second.expr_hash);
    assert_ne!(first.expr_hash, report.combo_hash);
    let plan = store
        .combine_continuation_plan(&study, second.id, 2)
        .unwrap()
        .unwrap();
    assert_eq!(plan.parent_ids, Some(vec![1, 2, 4]));
    columns[0].id = None;
    assert!(
        archive(13, &columns)
            .unwrap_err()
            .to_string()
            .contains("all input factor IDs")
    );
}

#[test]
fn direct_snapshot_training_requires_every_member_in_the_study() {
    let f = fixture();
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let study = load_study(&db, Some(1)).unwrap();
    let preflight = || store.dry_run_study_combine(Some("test"), &request(10, false));
    assert!(
        preflight()
            .unwrap_err()
            .to_string()
            .contains("all snapshot members")
    );
    assert!(
        FactorService::gru_inputs_in(&db, &study, 10)
            .unwrap_err()
            .to_string()
            .contains("all snapshot members")
    );
    db.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                VALUES(1,3,'draft','manual','now','now')",
        [],
    )
    .unwrap();
    assert!(preflight().is_err());
    db.execute(
        "UPDATE study_factors SET status='evaluated' WHERE factor_id=3",
        [],
    )
    .unwrap();
    assert_eq!(
        preflight().unwrap()["input_factor_ids"],
        serde_json::json!([1, 2, 3])
    );
    assert_eq!(
        FactorService::gru_inputs_in(&db, &study, 10).unwrap().len(),
        3
    );
}

#[test]
fn missing_bindings_and_damaged_archives_fail_closed() {
    let f = fixture();
    let store = &f.store;
    let db = Connection::open(store.path()).unwrap();
    let study = load_study(&db, Some(1)).unwrap();
    let run = store
        .create_study_combine_run(Some("test"), &request(12, false))
        .unwrap();
    db.execute_batch(
        "INSERT INTO factors(id,source,kind,expr_hash,created_at,updated_at)
             VALUES(9,'combine','lgbm','model','now','now');
         INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,
             train_start_date,train_end_date,combine_config_json,input_factors_json,folds_json,feature_importance_json,
             oos_predicted_cells,model_blob_sha256,training_plan_json)
            SELECT 9,'all-stock','000300.SH',60,'2024-01-01','2024-12-31','{}','[]','[]','[]',
                   0,lower(hex(zeroblob(32))),training_plan_json FROM study_combine_runs;
         UPDATE study_factor_sets SET spec_json=json_remove(spec_json,'$.parent_snapshot_version') WHERE id=12;
         UPDATE study_factor_sets SET spec_json=json_remove(spec_json,'$.parent_set_id') WHERE id=13;",
    ).unwrap();
    for id in [12, 13] {
        assert!(matches!(
            store.gru_training_publication(1, id),
            Err(Conflict(_))
        ));
        assert!(matches!(selection(&db, &study, id), Err(Conflict(_))));
    }
    let plan = store
        .combine_continuation_plan(&study, 9, 2)
        .unwrap()
        .unwrap();
    assert_eq!(plan.parent_ids.as_deref(), Some([1, 2, 4].as_slice()));
    assert!(
        store
            .published_combine_slices(&study, &plan, 2)
            .unwrap()
            .is_none()
    );
    // The archived v2 model must still be able to select its previously
    // unused fourth expression after the visible parent has moved to v3.
    db.execute_batch(
        "UPDATE studies SET current_segment_seq=2 WHERE id=1;
         UPDATE study_segments SET unlocked_at='now' WHERE study_id=1 AND seq=2;",
    )
    .unwrap();
    let scope = RollingSliceScope {
        study_id: 1,
        segment_seq: 2,
        build_segment_seq: 1,
        window_end: "2025-02-01".parse().unwrap(),
        resolved_segment_end: "2025-06-30".parse().unwrap(),
        holdout_unlocked_at: Some("now"),
    };
    let candidates = store
        .rolling_candidates_for_plan(&scope, &plan.spec, Some(&plan))
        .unwrap();
    assert_eq!(
        candidates.iter().map(|c| c.factor_id).collect::<Vec<_>>(),
        [1, 2, 4]
    );
    let new = FactorSetSliceRecord {
        cne5: None,
        segment_seq: 2,
        slice_seq: 1,
        window_start: "2024-11-01".into(),
        window_end: "2025-02-01".into(),
        effective_date: "2025-02-10".into(),
        factor_ids: vec![2, 4],
        ..plan.slices[0].clone()
    };
    let extended = store.publish_combine_slices(1, &plan, 2, &[new]).unwrap();
    assert_eq!(extended[0], plan.slices[0]);
    assert_eq!(extended[1].factor_ids, [2, 4]);
    assert_eq!(store.load_factor_set_slices(12).unwrap().len(), 1);
    assert!(db.prepare("SELECT 1 FROM study_factors WHERE study_id=1 AND factor_id=4 AND origin='seeded' AND status='evaluated'")
        .unwrap().exists([]).unwrap());
    db.execute_batch(
        "UPDATE factor_combine_specs SET training_plan_json=json_remove(training_plan_json,'$.source.Rolling.parent_snapshot');
         UPDATE study_combine_runs SET training_plan_json=json_set(training_plan_json,'$.source.Rolling.parent_ids',json('[1,2]'));",
    ).unwrap();
    assert!(matches!(
        store.combine_continuation_plan(&study, 9, 2),
        Err(Conflict(_))
    ));
    let inputs = Inputs {
        study: &study,
        ids: &run.input_factor_ids,
        config: &run.combine_config,
        dates: None,
    };
    assert!(matches!(inputs.restore(&db, &run), Err(Conflict(_))));
}
