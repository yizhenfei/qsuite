use super::*;
use qsuite_combine::{PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle};

#[test]
fn size_and_joint_survive_rolling_continuation_and_holdout_replay() {
    for style in [PostNeutralizeStyle::Size, PostNeutralizeStyle::VolSize] {
        assert_post_neutralize_continuation(style);
    }
}

#[test]
fn all_etf_rejects_size_before_input_resolution() {
    let f = Fixture::empty();
    let segments = test_segments();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let mut study = study_input("post-etf", &segments[..1], &phases);
    study.universe = "all-etf";
    study.neutralize = "market";
    let id = f.store.create_study(study).unwrap().id.to_string();
    for style in [PostNeutralizeStyle::Size, PostNeutralizeStyle::VolSize] {
        let mut input = CreateStudyCombineRunInput::default();
        input.combine_config.post_neutralize = Some(PostNeutralizeConfig {
            style,
            controls: PostNeutralizeControls::None,
            strength: 1.0,
            lookback_days: 20,
        });
        for err in [
            f.store
                .dry_run_study_combine(Some(&id), &input)
                .unwrap_err(),
            f.store
                .create_study_combine_run(Some(&id), &input)
                .unwrap_err(),
        ] {
            assert!(matches!(err, FactorServiceError::InvalidInput(_)));
            assert!(err.to_string().contains("all-etf"), "{err}");
        }
    }
}
