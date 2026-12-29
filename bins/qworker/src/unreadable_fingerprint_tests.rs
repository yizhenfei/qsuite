use super::*;

#[test]
fn unreadable_fingerprint_response_preserves_the_factor_id() {
    let mut fallback = false;
    let frame = encode_worker_response(
        55,
        Err(ProtoError::UnreadableFingerprint(i64::MAX).into()),
        ChunkExecStats::default(),
        WorkerTelemetry::default(),
        &mut fallback,
    )
    .unwrap();
    assert!(!fallback);
    let WorkerToMaster::Response {
        result: Err(err), ..
    } = WorkerToMaster::decode(&frame).unwrap()
    else {
        panic!("expected a failed response");
    };
    assert_eq!(err.kind, ErrorKind::UnreadableFingerprint(i64::MAX));
    assert!(!err.cancelled && !err.retryable);
}
