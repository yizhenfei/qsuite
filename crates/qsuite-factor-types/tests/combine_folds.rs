use qsuite_core::TradeDate;
use qsuite_factor_types::{
    combine::{
        CombineColumns, CombineConfig, CombineSlice, LinearMethod, LinearTrainParams,
        combine_segment_bounds, schedule_with_slices,
    },
    eval::observation_range,
};

fn date(day: u8) -> TradeDate {
    TradeDate::from_ymd(2024, 7, day).unwrap()
}

#[test]
fn unified_columns_preserve_anonymous_inputs_and_the_first_primary_position() {
    let config = CombineConfig {
        extra_factor_ids: Some(vec![8, 3]),
        ..Default::default()
    };
    let primary = [Some(8), None, Some(7), Some(8)];
    let extras = [Some(8), Some(3), None, Some(3)];
    let columns =
        CombineColumns::resolve(primary.into_iter(), extras.into_iter(), &config).unwrap();
    assert_eq!(columns.is_extra, [true, false, false, false, true, true]);
    assert_eq!(columns.appended_extra, [1, 2]);
    let mut slice = CombineSlice {
        slice_seq: 4,
        effective_date: date(3),
        factor_ids: vec![7, 3, 7, 8],
    };
    assert_eq!(columns.active_columns(&slice).unwrap(), [0, 2, 4, 5]);
    slice.factor_ids = vec![99];
    assert!(
        columns
            .active_columns(&slice)
            .unwrap_err()
            .to_string()
            .contains("slice #4 references unknown factor #99")
    );
    let Err(error) = CombineColumns::resolve(primary.into_iter(), std::iter::empty(), &config)
    else {
        panic!("missing extra was accepted")
    };
    assert!(
        error
            .to_string()
            .contains("extra_factor_ids entry #3 missing")
    );
}

#[test]
fn zero_parameter_folds_stop_before_the_two_price_rows() {
    let dates = [1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 15, 16].map(date);
    assert_eq!(combine_segment_bounds(&dates[..2], date(1), None), None);
    assert_eq!(
        combine_segment_bounds(&dates, date(1), Some(date(31))),
        Some((date(2), date(16)))
    );
    assert_eq!(
        combine_segment_bounds(&dates, date(4), None),
        Some((date(4), date(16)))
    );
    let config = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        retrain_every: 0,
        ..Default::default()
    };
    let slices = [1, 3, 10, 15, 16].map(|day| CombineSlice {
        slice_seq: usize::from(day),
        effective_date: date(day),
        factor_ids: if matches!(day, 1 | 15 | 16) {
            vec![1]
        } else {
            vec![1, 2]
        },
    });
    let obs = observation_range(4..dates.len(), 0);
    assert_eq!(obs, 3..10);
    let plan = schedule_with_slices(obs, &dates, &config, &slices);
    let windows: Vec<_> = plan
        .into_iter()
        .map(|(fold, slice)| (fold.pred, slice.unwrap().1))
        .collect();
    assert_eq!(windows, [(3..7, 3), (7..10, 10)]);
    assert!(schedule_with_slices(5..5, &dates, &config, &slices).is_empty());
}
