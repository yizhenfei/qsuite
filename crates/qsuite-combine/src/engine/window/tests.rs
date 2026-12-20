#[cfg(any(target_os = "linux", target_os = "macos"))]
mod faults;

use super::*;
use crate::engine::{common, schedule};
use crate::{CombineConfig, WindowMode};
use qsuite_data_engine::DataEngine;
use qsuite_eval::EvalContext;
use qsuite_factor::{FactorSpec, FieldSet, check_factor, evaluate_on_panel_from};

fn checked(text: &str) -> CheckedFactor {
    check_factor(&FactorSpec::parse_toml(&format!("[steps]\n{text}")).unwrap()).unwrap()
}

fn bits(xs: &[f32]) -> Vec<u32> {
    xs.iter().map(|v| v.to_bits()).collect()
}

fn reference(
    panel: &MarketPanel,
    mask: &UniverseMask,
    first: usize,
    checked: &[CheckedFactor],
    mode: FeaturePreprocess,
) -> Vec<Vec<f32>> {
    let layout = Samples::new(panel, mask, first, false);
    checked
        .iter()
        .map(|f| {
            let raw = evaluate_on_panel_from(f, panel, mask, first).unwrap();
            layout.preprocess(0..layout.rows, &raw.values, mode, None)
        })
        .collect()
}

#[test]
fn spill_threshold_and_sparse_selection_across_feature_waves() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, _) = common::configs(&dates);
    let mut factors: Vec<_> = (0..35)
        .map(|i| checked(&format!("output='close * {}'", i + 1)))
        .collect();
    factors[1] = checked("output='ts_sma(close, 5, 2)'");
    factors[5] = checked("a='ts_sma(close, 9, 2)'\noutput='ts_delay(a, 5)'");
    factors[12] = checked("output='ts_sma(close, 2, 2)'");
    factors[32] = checked("unused='ts_sma(close, 5, 1)'\noutput='ts_ret(close, 3)'");
    factors[34] = checked("output='ts_sma(ts_mean(close, 3), 3, 1)'");
    let mut data = DataEngine::new(store);
    let ctx = EvalContext::prepare(&mut data, &eval, 60, FieldSet::from_batch(&factors)).unwrap();
    let panel = ctx.panel();
    for (mode, window_mode, valid_window, step) in [
        (FeaturePreprocess::None, WindowMode::Rolling, 3, 5),
        (FeaturePreprocess::CsZscore, WindowMode::Rolling, 0, 1),
        (FeaturePreprocess::CsRank, WindowMode::Expanding, 3, 8),
        (FeaturePreprocess::CsRank, WindowMode::Rolling, 3, 23),
    ] {
        let cfg = CombineConfig {
            window_mode,
            train_window: 9,
            valid_window,
            label_horizon: 1,
            retrain_every: step,
            ..Default::default()
        };
        let history = cfg.required_history_days();
        let first = panel.eval_start_idx - history;
        let folds: Vec<_> = schedule(history..history + ctx.obs_dates().len(), &cfg).collect();
        let training = reference(panel, ctx.mask(), first, &factors, mode);
        let prediction = reference(panel, ctx.mask(), panel.eval_start_idx, &factors, mode);
        let layout = Samples::new(panel, ctx.mask(), first, false);
        let prefix = layout.row_offsets[history];
        assert!(layout.sample_cells.len() < layout.rows * layout.securities);
        if mode == FeaturePreprocess::None {
            assert_ne!(bits(&training[1][prefix..]), bits(&prediction[1]));
        }
        let labels = (0..layout.sample_cells.len())
            .map(|i| if i % 3 == 1 { f32::NAN } else { i as f32 })
            .collect::<Vec<_>>();
        let create =
            |limit| TrainingWindow::new(&layout, &labels, &folds, factors.len(), limit).unwrap();
        let bytes = create(usize::MAX).bytes();
        assert!(bytes > 0);
        for (limit, threads) in [(bytes, 1), (bytes - 1, 4)] {
            let mut cache = create(limit);
            assert_eq!(cache.on_disk(), limit < bytes);
            let mut builder =
                Features::new(panel, ctx.mask(), first, &factors, mode, threads, None).unwrap();
            assert_eq!(builder.extra_columns(), 3);
            assert_eq!(
                builder
                    .overrides
                    .iter()
                    .map(|(i, _)| *i)
                    .collect::<Vec<_>>(),
                [1, 5, 34]
            );
            let never = || false;
            while builder.next < history {
                builder
                    .advance((builder.next + 3).min(history), Some(&mut cache), &never)
                    .unwrap();
            }
            for (i, fold) in folds.iter().enumerate() {
                assert_eq!(builder.next, fold.pred.start);
                for rows in std::iter::once(&fold.train).chain(&fold.valid) {
                    let (x, y) = cache.dataset(rows.clone(), i, "reference", &never).unwrap();
                    let selected = layout
                        .samples(rows.clone())
                        .filter(|&s| labels[s].is_finite())
                        .collect::<Vec<_>>();
                    let expected = selected
                        .iter()
                        .flat_map(|&s| training.iter().map(move |col| col[s]))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        bits(&x),
                        bits(&expected),
                        "fold {i} {mode:?}, {window_mode:?}"
                    );
                    assert_eq!(y, selected.iter().map(|&s| labels[s]).collect::<Vec<_>>());
                }
                while builder.next < fold.pred.end {
                    let block = builder
                        .advance(
                            (builder.next + 4).min(fold.pred.end),
                            Some(&mut cache),
                            &never,
                        )
                        .unwrap();
                    let actual = block.matrix(block.samples.clone());
                    let expected = block
                        .samples
                        .clone()
                        .flat_map(|s| prediction.iter().map(move |col| col[s - prefix]))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        bits(&actual),
                        bits(&expected),
                        "prediction fold {i} {mode:?}, {window_mode:?}"
                    );
                    if let Storage::Disk(file) = &cache.storage {
                        assert!(file.file.metadata().unwrap().len() <= bytes as u64);
                    }
                }
            }
            assert!(cache.finished());
            assert_eq!(builder.extra_columns(), 0);
            if window_mode == WindowMode::Rolling {
                assert!(cache.written > cache.capacity);
                assert!(
                    cache
                        .dataset(folds[0].train.clone(), 0, "stale", &never)
                        .is_err()
                );
            }
            if let Storage::Disk(file) = &cache.storage {
                assert_eq!(file.file.metadata().unwrap().len(), bytes as u64);
            }
        }
    }
}

#[test]
fn rolling_cache_size_is_independent_of_the_evaluation_horizon() {
    let cfg = CombineConfig {
        train_window: 240,
        valid_window: 40,
        label_horizon: 10,
        embargo_days: Some(11),
        retrain_every: 20,
        ..Default::default()
    };
    let history = cfg.required_history_days();
    for horizon in [1211, 2422] {
        let rows = history + horizon + 2;
        let layout = Samples {
            rows,
            securities: 1,
            row_offsets: (0..=rows).collect(),
            sample_cells: (0..rows).collect(),
        };
        let folds = Vec::from_iter(schedule(history..history + horizon, &cfg));
        let labels = vec![1.; rows];
        let cache = TrainingWindow::new(&layout, &labels, &folds, 2363, 0).unwrap();
        assert_eq!(cache.capacity, 300);
        assert_eq!(cache.bytes(), 300 * 2363 * size_of::<f32>());
        assert!(cache.source.len() > cache.capacity);
        assert!(cache.on_disk());
    }
}

#[test]
fn cancelled_and_empty_windows_leave_no_readable_partial_dataset() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, cfg) = common::configs(&dates);
    let factors = [
        checked("output='close'"),
        checked("output='ts_sma(close,3,1)'"),
    ];
    let mut data = DataEngine::new(store);
    let history = cfg.required_history_days();
    let ctx = EvalContext::prepare(
        &mut data,
        &eval,
        history + 15,
        FieldSet::from_batch(&factors),
    )
    .unwrap();
    let mut b = Features::new(
        ctx.panel(),
        ctx.mask(),
        ctx.panel().eval_start_idx - history,
        &factors,
        FeaturePreprocess::None,
        2,
        None,
    )
    .unwrap();
    let folds = Vec::from_iter(schedule(history..history + ctx.obs_dates().len(), &cfg));
    let mut labels = vec![f32::NAN; b.layout.sample_cells.len()];
    let mut empty = TrainingWindow::new(&b.layout, &labels, &folds, 2, 0).unwrap();
    assert_eq!(empty.bytes(), 0);
    assert!(
        matches!(empty.dataset(folds[0].train.clone(),0,"training",&||false),Err(CombineError::Data(s)) if s.contains("no usable training"))
    );
    labels.fill(1.);
    let mut cache = TrainingWindow::new(&b.layout, &labels, &folds, 2, 0).unwrap();
    assert!(matches!(
        b.advance(history, Some(&mut cache), &|| true),
        Err(CombineError::Cancelled)
    ));
    assert_eq!(cache.written, 0);
    assert_eq!(b.next, 0);
    assert!(
        cache
            .dataset(folds[0].train.clone(), 0, "training", &|| false)
            .is_err()
    );
    b.advance(history, Some(&mut cache), &|| false).unwrap();
    assert!(matches!(
        cache.dataset(folds[0].train.clone(), 0, "training", &|| true),
        Err(CombineError::Cancelled)
    ));
}
