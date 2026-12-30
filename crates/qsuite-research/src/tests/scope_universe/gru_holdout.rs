use super::*;
use crate::gru::{RunConfig, execute};
use qsuite_factor_types::gru::{
    DevicePreference, GruHyperParams, GruTrainConfig, decode_gru_models_blob,
};
use qsuite_storage::blobs::read_blob;
use qsuite_worker_proto::KernelSession;
use std::sync::atomic::AtomicBool;

#[test]
fn gru_scope_replays_the_frozen_set_after_deletion_and_extends_only_holdout_folds() {
    let (f, study, mut data, _) = setup();
    let target = study.id.to_string();
    let blobs = f.dir.join("blobs");
    let set = build(&f, &target, &mut data, INDICES[1]);
    let db = Connection::open(f.store.path()).unwrap();
    let train = GruTrainConfig {
        scope_universe: set.set.spec.scope_universe.clone(),
        predict_scope: Some(PredictScope::Filtered),
        train_window: 20,
        valid_window: 4,
        label_horizon: 1,
        retrain_every: 10,
        seq_len: 3,
        gru: GruHyperParams {
            hidden_size: 4,
            epochs: 1,
            seeds: vec![42],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let config = RunConfig {
        eval: crate::combine::segment_template(&study, 1).unwrap(),
        train: Some(train.clone()),
        mine: None,
        arena_admission_gate: None,
        factor_set_id: Some(set.set.id),
        extra_factors: FactorService::gru_inputs_in(&db, &study, set.set.id).unwrap(),
        device: DevicePreference::Cpu,
        name: Some("scoped_gru".into()),
        description: None,
    };
    let raw = toml::to_string(&config).unwrap();
    let run = f
        .store
        .write_tx(|tx| -> Result<_, FactorServiceError> {
            let run = FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(1),
                    trials_total: 1,
                    config_hash: "test",
                    config_toml: &raw,
                },
                None,
            )?;
            FactorService::freeze_gru_plan_in(
                tx,
                &study,
                run.id,
                set.set.id,
                train.walk_forward().sampling().unwrap(),
                &config.extra_factors,
            )?;
            Ok(run)
        })
        .unwrap();
    assert!(
        f.store
            .delete_study_factor_set(Some(&target), set.set.id)
            .unwrap()
    );
    f.store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: run.id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    let done = KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        execute(&f.store, run.id, kernel, &blobs, &AtomicBool::new(false)).unwrap()
    });
    assert_eq!(done.status, GruMiningRunStatus::Completed, "{done:?}");
    let model = f
        .store
        .get_factor_full_detail_in_study(Some(study.id), "scoped_gru")
        .unwrap();
    assert_eq!(model.evals.len(), 1);
    let first_report = &model.evals[0];
    let coverage = first_report.detail.scope_coverage.as_ref().unwrap();
    assert!(coverage.prediction_ratio > coverage.universe_ratio);
    assert!(
        coverage
            .daily
            .iter()
            .any(|d| d.universe_count == 128 && d.prediction_count == 64)
    );
    let id = model.factor.id;
    let spec = model.gru_spec.unwrap();
    assert_eq!(spec.train_universe, INDICES[1]);
    assert_eq!(spec.factor_set_id, None);
    let weights = |sha: &str| decode_gru_models_blob(&read_blob(&blobs, sha).unwrap()).unwrap();
    let first = weights(&spec.model_blob_sha256);
    assert!(!first.is_empty());
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=? AND factor_id=?",
        [study.id, id],
    )
    .unwrap();
    let next = f.store.advance_study(&target).unwrap();
    assert_eq!(
        f.store
            .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs, None, None)
            .unwrap(),
        1
    );
    let after = f
        .store
        .get_factor_full_detail_in_study(Some(study.id), "scoped_gru")
        .unwrap();
    let original = after
        .evals
        .iter()
        .find(|e| e.summary.id == first_report.summary.id)
        .unwrap();
    assert_eq!(
        serde_json::to_value(&first_report.detail).unwrap(),
        serde_json::to_value(&original.detail).unwrap()
    );
    assert_eq!(
        after.gru_spec.unwrap().model_blob_sha256,
        spec.model_blob_sha256
    );
    let appended = f
        .store
        .get_segment_gru_model(id, study.id, 2)
        .unwrap()
        .unwrap();
    let both = weights(&appended.model_blob_sha256);
    assert!(both.len() > first.len());
    for (a, b) in first.iter().zip(&both) {
        assert_eq!(a.pred_start, b.pred_start);
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    let replay = f
        .store
        .gru_continuation_plan(&next, id, 3, &spec)
        .unwrap()
        .unwrap();
    assert!(replay.slices.len() > set.slices.len());
    assert!(replay.slices.starts_with(&set.slices));
    assert_eq!(replay.spec.scope_universe, spec.gru_config.scope_universe);
    assert_fk(&db);
}
