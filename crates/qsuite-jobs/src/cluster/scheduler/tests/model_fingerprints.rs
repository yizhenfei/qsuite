use super::*;
use qsuite_factor_types::{FingerprintConfigHash, eval::FactorFingerprint};

#[test]
fn model_fingerprints_charge_each_source_and_validate_binary_replies_in_order() {
    let date = "2025-02-01".parse().unwrap();
    let request = ComputeRequest::EvalGru(EvalGruRequest {
        eval: qsuite_eval::EvalConfig::new(date),
        fp: Default::default(),
        task: GruEvalTask::Fingerprints {
            sources: [42, 9]
                .map(|id| {
                    (
                        id,
                        WireFactorSource::Expr {
                            expr_toml: "[steps]\noutput='close'".into(),
                        },
                    )
                })
                .to_vec(),
        },
        blobs: vec![],
    });
    let bucket = CostBucket::from(&request);
    assert_eq!(bucket.key(), "EvalGru.Fingerprints");
    assert_eq!(bucket.cold().0, "factor");
    let input = Input::new(request, None).unwrap();
    assert_eq!(input.len(), 1);
    assert_eq!(input.max_parallelism, 2);
    assert_eq!(input.units(0..1), 2);
    let mut blobs = vec![];
    let mut fingerprint = |id| {
        let fp = FactorFingerprint {
            fp_config_hash: FingerprintConfigHash::new("train").unwrap(),
            data_latest_date: date,
            start_date: date,
            end_date: date,
            universe: "all-stock".into(),
            neutralize: qsuite_eval::NeutralizeMode::None,
            sample_days: 1,
            security_count: 2,
            coverage_ratio: 1.0,
            data: vec![32, -32],
        };
        (id, WireFingerprint::attach(fp, &mut blobs).unwrap())
    };
    let out = ComputeFingerprintsOutput {
        meta: ContextMeta {
            warmup_days: 0,
            fp_config_hash: "train".into(),
            panel_scope: "train-panel".into(),
            expected_dims: (2, 1),
        },
        fingerprints: vec![fingerprint(42), fingerprint(9)],
        perf: Default::default(),
        blobs,
    };
    let response = |o| ComputeResponse::EvalGru(Box::new(EvalGruResponse::Fingerprints(o)));
    let valid = response(out.clone());
    input.validate(0..1, &valid).unwrap();
    assert_eq!(
        batch::result_size(&valid).unwrap(),
        serde_json::to_vec(&valid).unwrap().len() + out.blobs.len()
    );
    let mut mismatch = out.clone();
    mismatch.fingerprints[0].0 = 9;
    assert!(input.validate(0..1, &response(mismatch)).is_err());
    let mut mismatch = out.clone();
    mismatch.meta.expected_dims = (1, 2);
    assert!(input.validate(0..1, &response(mismatch)).is_err());
    let mut corrupt = out;
    corrupt.blobs[1] ^= 1;
    assert!(input.validate(0..1, &response(corrupt)).is_err());
    let wrong = ComputeResponse::EvalGru(Box::new(EvalGruResponse::Screened(vec![])));
    assert!(input.validate(0..1, &wrong).is_err());
}
