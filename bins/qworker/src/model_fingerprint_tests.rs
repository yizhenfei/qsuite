use super::*;

#[test]
fn archived_fingerprints_advertise_the_training_panel_scope() {
    let result = |reply| Ok(ComputeResponse::EvalGru(Box::new(reply)));
    let reply = EvalGruResponse::Fingerprints(ComputeFingerprintsOutput {
        meta: ContextMeta {
            warmup_days: 0,
            fp_config_hash: "train-fp".into(),
            panel_scope: "train-panel".into(),
            expected_dims: (2, 1),
        },
        fingerprints: vec![],
        perf: Default::default(),
        blobs: vec![],
    });
    assert_eq!(response_panel_scope(&result(reply)), Some("train-panel"));
    assert_eq!(
        response_panel_scope(&result(EvalGruResponse::Screened(vec![4]))),
        None
    );
}
