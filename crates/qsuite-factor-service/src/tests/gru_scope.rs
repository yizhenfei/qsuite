use super::*;
use qsuite_factor_types::{combine::PredictScope, gru::GruTrainConfig};
use rusqlite::params;

#[test]
fn gru_scope_migration_keeps_models_without_synthetic_training_evidence() {
    let dir = Fixture::empty_dir();
    let _guard = DirGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("old.db");
    let db = FactorService::open_at_version(&path, 43).unwrap();
    db.execute_batch(
        "INSERT INTO factors(id,market,name,kind,expr_hash,source,created_at,updated_at)
             VALUES(21,'cn_a','leg','gru','old','gru','now','now');
         INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,
             train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells)
             VALUES(21,'all-stock','000300.SH',60,'2024-01-01','2024-12-31','{}','[]','old-hash','[]',51);",
    ).unwrap();
    drop(db);
    let db = FactorService::open_at_version(&path, 44).unwrap();
    let row: (String, i64, Option<String>) = db.query_row(
        "SELECT model_blob_sha256,oos_predicted_cells,training_plan_json FROM factor_gru_specs WHERE factor_id=21", [],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
    ).unwrap();
    assert_eq!(row, ("old-hash".into(), 51, None));
    for (table, column) in [
        ("gru_mining_runs", "training_plan_json"),
        ("factor_gru_segment_models", "continuation_slices_json"),
    ] {
        assert!(
            db.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name=?")
                .unwrap()
                .exists([table, column])
                .unwrap()
        );
    }
    assert_fk(&db);
}

#[test]
fn gru_scope_freezes_inputs_through_set_deletion_recovery_and_holdout() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let study = store
        .create_study(CreateStudyInput {
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            ..study_input(
                "scoped",
                &test_segments(),
                &[
                    binding(PhaseKind::FactorScreening, 1),
                    binding(PhaseKind::FactorCombine, 1),
                    binding(PhaseKind::HoldoutAudit, 2),
                ],
            )
        })
        .unwrap();
    let parent = create_accepted(store, "signal", "open");
    let db = Connection::open(store.path()).unwrap();
    let spec = serde_json::json!({"scope_universe":"000300.SH",
        "rolling":{"step_bars":20,"window_bars":60,"eval_horizon":5,"auto_import_global":false}});
    db.execute(
        "INSERT INTO study_factor_sets(id,study_id,name,source_kind,spec_json,created_at,updated_at,factor_count,eval_config_hash)
         VALUES(10,?,'scoped','derived',?,'now','now',1,'eval')",
        params![study.id,spec.to_string()],
    ).unwrap();
    db.execute(
        "INSERT INTO study_factor_set_slices(set_id,segment_seq,slice_seq,window_start,window_end,
         effective_date,eval_config_hash,factor_ids_json,created_at)
         VALUES(10,1,0,'2024-05-01','2024-08-01','2024-08-12','eval',?,'now')",
        [format!("[{}]", parent.id)],
    )
    .unwrap();
    db.execute(
        "INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(10,?)",
        [parent.id],
    )
    .unwrap();
    let inputs = FactorService::gru_inputs_in(&db, &study, 10).unwrap();
    let cfg = GruTrainConfig {
        scope_universe: FactorService::resolve_model_scope_in(&db, &study, Some(10), None).unwrap(),
        predict_scope: Some(PredictScope::All),
        ..Default::default()
    };
    let run = store
        .write_tx(|tx| -> Result<_, FactorServiceError> {
            let run = FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(1),
                    trials_total: 1,
                    config_hash: "hash",
                    config_toml: "[eval]\nic_horizon=1",
                },
                None,
            )?;
            FactorService::freeze_gru_plan_in(
                tx,
                &study,
                run.id,
                10,
                cfg.walk_forward().sampling().unwrap(),
                &inputs,
            )?;
            Ok(run)
        })
        .unwrap();
    let publication =
        |c: &GruTrainConfig| store.gru_run_publication(run.id, study.id, 10, c, &inputs);
    let (slices, key) = publication(&cfg).unwrap();
    assert_eq!(slices[0].factor_ids, vec![parent.id]);
    assert!(key.is_some());
    db.execute_batch("PRAGMA foreign_keys=ON; DELETE FROM study_factor_sets WHERE id=10;")
        .unwrap();
    assert_eq!(publication(&cfg).unwrap(), (slices.clone(), key));
    assert!(
        publication(&GruTrainConfig {
            predict_scope: None,
            ..cfg.clone()
        })
        .is_err()
    );
    store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: run.id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    let mut eval = report(&parent, "all-stock");
    eval.expr_hash = "scoped-gru".into();
    let (model, _) = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("child"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Combine,
                    mining_arena_id: None,
                    job_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(1),
                    model_blob_sha256: &"a".repeat(64),
                    factor_set_id: Some(10),
                    gru_config: &cfg,
                    extra_factors: &inputs,
                    folds: &[],
                    oos_predicted_cells: 80,
                    report: &eval,
                    fingerprint: None,
                },
                true,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run.id,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: &eval.expr_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    let spec = store
        .get_factor_detail_in_study(Some(study.id), &model.id.to_string())
        .unwrap()
        .gru_spec
        .unwrap();
    assert_eq!(spec.factor_set_id, None);
    assert_eq!(spec.train_universe, "000300.SH");
    let next = store.advance_study("scoped").unwrap();
    let load = |segment| store.gru_continuation_plan(&next, model.id, segment, &spec);
    assert_eq!(load(2).unwrap().unwrap().slices, slices);
    let mut extended = slices.clone();
    extended.push(FactorSetSliceRecord {
        cne5: None,
        segment_seq: 2,
        slice_seq: 1,
        effective_date: "2026-03-30".into(),
        ..slices[0].clone()
    });
    store
        .save_segment_gru_with_slices(
            &SegmentGruModelRecord {
                factor_id: model.id,
                study_id: study.id,
                segment_seq: 2,
                extra_factors: inputs.clone(),
                model_blob_sha256: "b".repeat(64),
                folds: vec![],
                oos_predicted_cells: 81,
                created_at: String::new(),
            },
            &extended,
        )
        .unwrap();
    assert_eq!(load(3).unwrap().unwrap().slices, extended);
    db.execute(
        "UPDATE factor_gru_segment_models SET continuation_slices_json='[]' WHERE factor_id=?",
        [model.id],
    )
    .unwrap();
    assert!(load(3).is_err());
    db.execute(
        "UPDATE factor_gru_specs SET training_plan_json=NULL WHERE factor_id=?",
        [model.id],
    )
    .unwrap();
    assert!(load(2).is_err());
    assert_fk(&db);
}
