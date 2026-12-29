use super::*;

fn request(eval: EvalConfig) -> EvalGruRequest {
    let mut blobs = vec![];
    let sources = vec![
        (17, make_linear_combine(&eval, vec![0.5, 0.5], &mut blobs)),
        (3, make_real_gru_source(&eval, 105, &mut blobs)),
        (12, expr_src("close")),
    ];
    EvalGruRequest {
        eval,
        fp: FingerprintConfig {
            sample_days: 5,
            ..Default::default()
        },
        task: GruEvalTask::Fingerprints { sources },
        blobs,
    }
}

#[test]
fn archived_models_and_expression_share_training_grid_and_round_trip_binary_attachments() {
    let (_dir, kernel, mut eval) = gru_test_kernel(1);
    eval.end = Some("2024-01-14".parse().unwrap());
    let req = request(eval.clone());
    assert_eq!(req.task.parallelism_limit(), Some(2));
    assert_eq!(GruEvalTask::Prepare.parallelism_limit(), Some(1));
    let fp = req.fp.clone();
    let payload = ComputeRequest::EvalGru(req.clone());
    assert_eq!(payload.kind(), ComputeKind::EvalGru);
    assert_eq!(payload.estimated_units(), 3);
    assert!(!payload.requires_lightgbm());
    let frame = MasterToWorker::Request {
        req_id: 7,
        manifest_id: None,
        estimated_core_secs: None,
        payload,
    }
    .encode()
    .unwrap();
    assert_eq!(
        decode_frame::<serde_json::Value>(&frame).unwrap().1,
        req.blobs
    );
    let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&frame).unwrap() else {
        panic!("missing request")
    };
    let response = kernel.execute(payload, &AtomicBool::new(false)).unwrap();
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);
    assert_eq!(response.completed_units(3), 3);
    let frame = WorkerToMaster::Response {
        req_id: 7,
        result: Ok(response),
        telemetry: Default::default(),
        stats: Default::default(),
    }
    .encode()
    .unwrap();
    let (json, tail) = decode_frame::<serde_json::Value>(&frame).unwrap();
    assert!(!tail.is_empty());
    assert!(
        json["Response"]["result"]["Ok"]["EvalGru"]["Fingerprints"]
            .get("blobs")
            .is_none()
    );
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::EvalGru(reply)),
        ..
    } = WorkerToMaster::decode(&frame).unwrap()
    else {
        panic!("missing response")
    };
    let EvalGruResponse::Fingerprints(out) = *reply else {
        panic!("missing fingerprints")
    };
    assert_eq!(out.blobs, tail);
    assert_eq!(
        out.fingerprints.iter().map(|i| i.0).collect::<Vec<_>>(),
        [17, 3, 12]
    );
    let ComputeResponse::FingerprintsComputed(expected) = kernel
        .execute(
            ComputeRequest::ComputeFingerprints(ComputeFingerprintsBatch {
                eval,
                fp,
                warmup_days: 0,
                items: vec![(12, "[steps]\noutput='close'".into())],
            }),
            &AtomicBool::new(false),
        )
        .unwrap()
    else {
        panic!("missing reference fingerprint")
    };
    assert_eq!(out.meta.fp_config_hash, expected.meta.fp_config_hash);
    assert_eq!(out.meta.expected_dims, expected.meta.expected_dims);
    assert_eq!(
        out.fingerprints[2].1.blob_sha256,
        expected.fingerprints[0].1.blob_sha256
    );
    for (_, wire) in out.fingerprints {
        assert_eq!(wire.fp_config_hash, out.meta.fp_config_hash);
        assert_eq!(
            (wire.security_count, wire.sample_days),
            out.meta.expected_dims
        );
        assert_eq!(wire.end_date, "2024-01-14");
        wire.verify_zlib_stream(&out.blobs).unwrap();
    }
}

#[test]
fn source_validation_routing_cancellation_and_peak_memory() {
    let (_dir, kernel, eval) = gru_test_kernel(2);
    let req = request(eval);
    let peak = estimate_eval_gru_private_bytes(&req, 15, 32, 2).unwrap();
    assert!(peak > req.blobs.len() as u64);
    let mut no_bytes = req.clone();
    no_bytes.blobs.clear();
    assert_eq!(
        peak - estimate_eval_gru_private_bytes(&no_bytes, 15, 32, 2).unwrap(),
        req.blobs.len() as u64
    );
    let mut routed = req.clone();
    let GruEvalTask::Fingerprints { sources } = &mut routed.task else {
        unreachable!()
    };
    let WireFactorSource::Combine { model_kind, .. } = &mut sources[0].1 else {
        unreachable!()
    };
    *model_kind = CombineModelKind::Lgbm;
    assert!(ComputeRequest::EvalGru(routed).requires_lightgbm());
    let run = |req, stop| kernel.execute(ComputeRequest::EvalGru(req), &AtomicBool::new(stop));
    assert!(matches!(run(req.clone(), true), Err(ProtoError::Cancelled)));
    let mut invalid = req.clone();
    invalid.blobs[0] ^= 1;
    assert!(matches!(
        run(invalid, false),
        Err(ProtoError::Invalid("blob sha256 mismatch"))
    ));
    let mut duplicate = req.clone();
    let GruEvalTask::Fingerprints { sources } = &mut duplicate.task else {
        unreachable!()
    };
    sources[0].0 = sources[1].0;
    assert!(matches!(run(duplicate, false), Err(ProtoError::Invalid(_))));
    let mut serial = req.clone();
    let GruEvalTask::Fingerprints { sources } = &mut serial.task else {
        unreachable!()
    };
    sources.retain(|(_, source)| source.has_gru());
    assert_eq!(serial.task.parallelism_limit(), Some(1));
    assert!(run(serial, false).is_ok());
    assert!(matches!(
        run(
            EvalGruRequest {
                task: GruEvalTask::Fingerprints { sources: vec![] },
                ..req
            },
            false
        ),
        Err(ProtoError::Invalid(_))
    ));
    assert_eq!(kernel.broker.external_leased(), 0);
}
