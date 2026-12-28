use super::*;

#[test]
fn gru_expiry_is_local_to_the_result_even_with_identical_storage_messages() {
    let text = ProtoError::MarketLockTimeout(1800).to_string();
    for classify in [proto_error, gru_proto_error] {
        assert!(matches!(
            classify(ProtoError::MarketLockTimeout(1800)),
            FactorServiceError::MarketLockTimeout(reason) if reason == text
        ));
        assert!(matches!(
            classify(ProtoError::Storage(text.clone())),
            FactorServiceError::Storage(_)
        ));
        assert!(matches!(
            classify(ProtoError::Cancelled),
            FactorServiceError::Interrupted(_)
        ));
    }
}
