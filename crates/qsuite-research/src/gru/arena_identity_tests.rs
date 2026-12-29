use super::model_identity;

#[test]
fn logical_model_hash_separates_continuations_without_changing_unbound_trials() {
    let worker = "original-worker-hash";
    assert_eq!(model_identity(worker, None).unwrap(), worker);
    let hash = model_identity(worker, Some("parent-v1")).unwrap();
    assert_eq!(hash.len(), 64);
    assert_ne!(hash, model_identity(worker, Some("parent-v2")).unwrap());
    assert_ne!(
        hash,
        model_identity("other-inputs", Some("parent-v1")).unwrap()
    );
    assert_eq!(hash, model_identity(worker, Some("parent-v1")).unwrap());
}
