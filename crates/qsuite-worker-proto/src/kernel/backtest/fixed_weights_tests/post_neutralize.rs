use super::*;
use qsuite_backtest::DailyFactorTable;
use qsuite_combine::{PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle};

#[test]
fn size_and_joint_change_gru_meta_scores_and_match_replay() {
    assert_meta_export(Fixture::with_width(36), true);
}

pub(super) fn assert_style_replay(
    fixture: &Fixture,
    cache: &Arc<BacktestSignalCache>,
    original: &WireFactorSource,
    bytes: &[u8],
    base: &DailyFactorTable,
) {
    let date = fixture.dates[33];
    assert!(base.slice_on(date).len() >= 30);
    for style in [PostNeutralizeStyle::Size, PostNeutralizeStyle::VolSize] {
        let mut source = original.clone();
        let WireFactorSource::Combine {
            post_neutralize, ..
        } = &mut source
        else {
            panic!("expected composite")
        };
        *post_neutralize = Some(PostNeutralizeConfig {
            style,
            lookback_days: 10,
            strength: 0.75,
            controls: PostNeutralizeControls::None,
        });
        let (scores, origin, _) = fixture.resolve(cache, &source, bytes, (25, 40)).unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert_eq!(base.slice_on(date).len(), scores.slice_on(date).len());
        assert!(
            base.slice_on(date)
                .iter()
                .zip(scores.slice_on(date))
                .any(|(x, y)| x.value.to_bits() != y.value.to_bits())
        );
        fixture.check_hot(cache, &source, bytes, (25, 40));
    }
}
