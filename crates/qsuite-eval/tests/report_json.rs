use qsuite_eval::{EvalError, NeutralizeMode, UniverseSpec};

#[test]
fn universe_and_modes_round_trip_across_the_public_json_boundary() {
    for text in ["000300.SH", "all-stock", "all-etf"] {
        let universe: UniverseSpec = text.parse().unwrap();
        let json = serde_json::to_string(&universe).unwrap();
        let recovered: UniverseSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(recovered.to_string(), text);
        let mode = NeutralizeMode::default_for(&recovered);
        assert_eq!(serde_json::to_value(mode).unwrap(), mode.to_string());
    }
    let error = "unknown".parse::<UniverseSpec>().unwrap_err();
    let error = EvalError::from(error);
    assert!(matches!(error, EvalError::InvalidConfig(_)));
    assert_eq!(error.exit_code(), 1);
}
