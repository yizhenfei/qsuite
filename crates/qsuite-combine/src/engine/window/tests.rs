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

#[test]
fn scratch_size_estimation_and_volume_probe() {
    assert_eq!(estimate_combine_window_bytes(10, 100, 4), Some(16_000));
    assert_eq!(estimate_combine_window_bytes(usize::MAX, 2, 2), None);
    assert_eq!(combine_scratch_required_bytes(1024, 1024), Some(0));
    assert_eq!(
        combine_scratch_required_bytes(1025, 1024),
        Some(4096 + 4 * 1024 * 1024)
    );
    let large = 200 * 1024 * 1024u64;
    assert_eq!(
        combine_scratch_required_bytes(large + 1, 0),
        Some(large + 4096 + large / 20)
    );
    assert_eq!(combine_scratch_required_bytes(u64::MAX, 0), None);
    let dir = default_scratch_dir();
    if let Some(stats) = probe_scratch_volume(&dir) {
        assert!(stats.volume_id.starts_with("vol:"));
        assert!(!stats.volume_id.contains('/'));
        assert!(stats.total_bytes > 0);
        assert_eq!(
            scratch_reserve_bytes(stats.total_bytes, None),
            (stats.total_bytes / 20).min(1024 * 1024 * 1024)
        );
        assert_eq!(scratch_reserve_bytes(stats.total_bytes, Some(1234)), 1234);
    }
}

#[test]
fn spill_respects_scratch_admission_and_tracks_high_water() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };
    struct MockLease {
        active: Arc<AtomicBool>,
        high_water: Arc<AtomicU64>,
    }
    impl ScratchLease for MockLease {
        fn record_high_water(&self, bytes: u64) {
            self.high_water.fetch_max(bytes, Ordering::AcqRel);
        }
    }
    impl Drop for MockLease {
        fn drop(&mut self) {
            self.active.store(false, Ordering::Release);
        }
    }
    struct MockAdmission {
        reject: bool,
        active: Arc<AtomicBool>,
        high_water: Arc<AtomicU64>,
        seen_required: Arc<AtomicU64>,
    }
    impl ScratchAdmission for MockAdmission {
        fn reserve(
            &self,
            _logical_bytes: u64,
            required_bytes: u64,
        ) -> Result<Box<dyn ScratchLease>, CombineError> {
            self.seen_required.store(required_bytes, Ordering::Release);
            if self.reject {
                return Err(CombineError::InsufficientScratch("full".into()));
            }
            self.active.store(true, Ordering::Release);
            Ok(Box::new(MockLease {
                active: self.active.clone(),
                high_water: self.high_water.clone(),
            }))
        }
    }

    let active = Arc::new(AtomicBool::new(false));
    let high_water = Arc::new(AtomicU64::new(0));
    let seen_required = Arc::new(AtomicU64::new(0));
    let deny = MockAdmission {
        reject: true,
        active: active.clone(),
        high_water: high_water.clone(),
        seen_required: seen_required.clone(),
    };
    let created = AtomicBool::new(false);
    let err = spill::Spill::new(1024, Some(&deny), |_| -> std::io::Result<std::fs::File> {
        created.store(true, Ordering::Release);
        tempfile::tempfile()
    });
    assert!(matches!(err, Err(CombineError::InsufficientScratch(_))));
    assert!(!created.load(Ordering::Acquire));
    assert_eq!(
        seen_required.load(Ordering::Acquire),
        combine_scratch_required_bytes(1024, 0).unwrap()
    );

    let allow = MockAdmission {
        reject: false,
        active: active.clone(),
        high_water: high_water.clone(),
        seen_required: seen_required.clone(),
    };
    let mut sp = spill::Spill::new(64, Some(&allow), |_| tempfile::tempfile()).unwrap();
    assert!(active.load(Ordering::Acquire));
    sp.write_page(0, &[1u8; 40]).unwrap();
    sp.write_page(0, &[2u8; 40]).unwrap();
    assert_eq!(high_water.load(Ordering::Acquire), 64);
    drop(sp);
    assert!(!active.load(Ordering::Acquire));

    // Create failure releases lease cleanly on drop.
    let err = spill::Spill::new(64, Some(&allow), |_| -> std::io::Result<std::fs::File> {
        Err(std::io::Error::other("boom"))
    });
    assert!(err.is_err());
    assert!(!active.load(Ordering::Acquire));
}
