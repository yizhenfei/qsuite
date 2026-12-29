use super::*;

#[tokio::test]
async fn unreadable_fingerprint_reaches_the_caller_without_a_retry_or_revision_update() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    let mut run = start(&c, request(3, 1), 3);
    let (id, batch) = receive(&mut rx).await;
    assert_eq!(batch.added_reps[1].factor_id, 2);
    respond(&c, 2, id, Err(ProtoError::UnreadableFingerprint(2)));
    let result = timeout(Duration::from_secs(5), &mut run.job)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ProtoError::UnreadableFingerprint(2))));
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
    assert!(c.screen_revisions.lock().unwrap().is_empty());
}
