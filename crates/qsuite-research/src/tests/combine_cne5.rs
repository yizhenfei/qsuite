use super::*;
use qsuite_core::cne5::Cne5ReturnKind;
use qsuite_storage::blobs::read_blob;
use qsuite_worker_proto::{
    Cne5Attachment, Cne5Output, ComputeKind, ComputeRequest, ComputeResponse, KernelBackend,
    KernelSession, ProtoError, attach_dedup_blob, sha256_hex,
};
use std::sync::atomic::AtomicBool;

// CNE5D1 with zero days and an empty Zstandard frame.
const CURVE: &[u8] = b"CNE5D1\0\x01\0\0\0\0\x28\xb5\x2f\xfd\x20\0\x01\0\0";

fn study_fixture() -> (Fixture, StudyRecord, Vec<i64>) {
    let f = Fixture::empty();
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-12".into(),
        end_date: Some("2024-01-24".into()),
    }];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let mut input = study_input("cne5", &segments, &phases);
    input.neutralize = "market";
    input.min_list_days = 0;
    let study = f.store.create_study(input).unwrap();
    let ids = ["open", "high"].map(|field| {
        create_manual_in_study(
            &f.store,
            study.id,
            None,
            &format!("[steps]\noutput = '{field} / close'"),
        )
        .id
    });
    f.store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?",
                [study.id],
            )?;
            Ok(())
        })
        .unwrap();
    (f, study, ids.to_vec())
}

fn spec_hash(kind: ComputeKind) -> String {
    sha256_hex(format!("{kind:?}").as_bytes())
}

// Keep real model and fingerprint attachments. Only supply the missing daily curve.
struct WithDiagnostics<'a>(&'a mut dyn KernelBackend);

impl KernelBackend for WithDiagnostics<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        match &req {
            ComputeRequest::EvalCombine(r) => assert!(r.diagnose_cne5),
            ComputeRequest::RunGruTrain(r) => assert!(r.diagnose_cne5),
            ComputeRequest::FinalizeGru(r) => assert!(r.diagnose_cne5),
            _ => {}
        }
        let kind = req.kind();
        let mut response = self.0.execute_request(req, stop)?;
        let (report, attachment, blobs) = match &mut response {
            ComputeResponse::CombineCompleted(out) => {
                out.cne5_warning = None;
                (&out.report.eval, &mut out.cne5, &mut out.blobs)
            }
            ComputeResponse::CombineEvaluated(out) => {
                out.cne5_warning = None;
                (&out.report, &mut out.cne5, &mut out.blobs)
            }
            ComputeResponse::RunGruTrain(out) => {
                out.cne5_warning = None;
                (&out.report, &mut out.cne5, &mut out.blobs)
            }
            _ => return Ok(response),
        };
        assert!(attachment.is_none());
        let output = Cne5Output {
            summary: Default::default(),
            eval_config_hash: report.eval_config_hash.clone(),
            cne5_spec_hash: spec_hash(kind),
            start_date: report.config.start_date,
            end_date: report.config.end_date,
            blobs: Vec::new(),
        };
        let sha256 = sha256_hex(CURVE);
        let curve = attach_dedup_blob(blobs, &mut Default::default(), &sha256, CURVE)?;
        *attachment = Some(Box::new(Cne5Attachment {
            output,
            curve,
            sha256,
        }));
        Ok(response)
    }
}

fn assert_archived(f: &Fixture, study: &StudyRecord, id: i64, kind: ComputeKind) {
    let row = f
        .store
        .get_factor_cne5(study.id, 1, id, &spec_hash(kind))
        .unwrap()
        .unwrap();
    assert_eq!(row.ret_kind, Cne5ReturnKind::O2o);
    assert_eq!(row.universe, study.universe);
    let db = Connection::open(f.store.path()).unwrap();
    let (hash, latest): (String, String) = db
        .query_row(
            "SELECT e.eval_config_hash, e.data_latest_date FROM study_segment_evals se
             JOIN factor_evals e ON e.id=se.eval_id WHERE se.factor_id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(row.eval_config_hash, hash);
    assert_eq!(row.data_latest_date.to_string(), latest);
    assert_eq!(
        read_blob(&f.dir.join("blobs"), &row.daily_blob_sha256).unwrap(),
        CURVE
    );
}

#[test]
fn combine_and_reused_model_commit_diagnostics_atomically() {
    let (f, study, ids) = study_fixture();
    let mut market = curation_market(&f);
    let store = &f.store;
    let blobs = f.dir.join("blobs");
    let mut input = CreateStudyCombineRunInput {
        input_factor_ids: Some(ids),
        combine_config: qsuite_combine::CombineConfig {
            train_window: 3,
            valid_window: 0,
            label_horizon: 1,
            retrain_every: 3,
            linear: Some(Default::default()),
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Connection::open(store.path()).unwrap();
    KernelSession::with_local_cache(&mut market, &ComputePool::new(2), |kernel| {
        let mut backend = WithDiagnostics(kernel);
        let mut execute =
            |id| store.execute_study_combine_run_with_backend(id, &mut backend, &blobs, None);
        let first = store.create_study_combine_run(None, &input).unwrap();
        db.execute_batch(
            "CREATE TRIGGER fail_diagnostic BEFORE INSERT ON factor_cne5_evals
             BEGIN SELECT RAISE(ABORT,'diagnostic rejected'); END;",
        )
        .unwrap();
        assert!(
            execute(first.id)
                .unwrap_err()
                .to_string()
                .contains("diagnostic rejected")
        );
        assert!(
            store
                .get_study_combine_run(first.id)
                .unwrap()
                .run
                .result_factor_id
                .is_none()
        );
        assert!(store.active_model_blob_hashes().unwrap().is_empty());
        db.execute_batch("DROP TRIGGER fail_diagnostic").unwrap();
        let id = execute(first.id).unwrap().result_factor_id.unwrap();
        assert_archived(&f, &study, id, ComputeKind::RunCombine);

        // Simulate an archived model whose current segment evaluation is missing.
        db.execute("DELETE FROM study_segment_evals WHERE factor_id=?", [id])
            .unwrap();
        let reuse = store.create_study_combine_run(None, &input).unwrap();
        let done = execute(reuse.id).unwrap();
        assert_eq!(done.status, StudyCombineRunStatus::Completed);
        assert_eq!(done.result_factor_id, Some(id));
        assert_archived(&f, &study, id, ComputeKind::EvalCombine);

        input.combine_config.retrain_every = 1;
        let sharded = store.create_study_combine_run(None, &input).unwrap();
        let id = execute(sharded.id).unwrap().result_factor_id.unwrap();
        assert_archived(&f, &study, id, ComputeKind::FinalizeCombine);
    });
}

#[test]
fn gru_study_training_archives_both_single_and_finalized_diagnostics() {
    let (f, study, ids) = study_fixture();
    let set = f
        .store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "channels".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: Default::default(),
                factor_ids: Some(ids),
            },
        )
        .unwrap()
        .set;
    let mut cfg = shard_checkpoint::gru_sharded_config();
    cfg.factor_set_id = Some(set.id);
    let db = Connection::open(f.store.path()).unwrap();
    cfg.extra_factors = FactorService::gru_inputs_in(&db, &study, set.id).unwrap();
    let mut market = curation_market(&f);
    KernelSession::with_local_cache(&mut market, &ComputePool::new(2), |kernel| {
        for (name, retrain_every, kind) in [
            ("single", 4, ComputeKind::RunGruTrain),
            ("sharded", 1, ComputeKind::FinalizeGru),
        ] {
            cfg.name = Some(name.into());
            cfg.train.as_mut().unwrap().retrain_every = retrain_every;
            let run = f
                .store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(1),
                    trials_total: 1,
                    config_hash: name,
                    config_toml: &toml::to_string(&cfg).unwrap(),
                })
                .unwrap();
            let done = crate::gru::execute(
                &f.store,
                run.id,
                &mut WithDiagnostics(kernel),
                &f.dir.join("blobs"),
                &AtomicBool::new(false),
            )
            .unwrap();
            assert_eq!(done.status, GruMiningRunStatus::Completed);
            let id = f.store.list_gru_mining_attempts(run.id).unwrap()[0]
                .factor_id
                .unwrap();
            assert_archived(&f, &study, id, kind);
        }
    });
}
