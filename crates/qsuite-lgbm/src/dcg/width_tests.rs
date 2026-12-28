use super::*;
use crate::{LgbmLibrary, TrainParams};
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn non_ranking_reads_and_ranking_initialization_share_only_the_width_permit() {
    let gate = Gate::default();
    let dcg = gate.enter(Access::Write, false, &|| false).unwrap();
    let plain = gate.enter(Access::None, false, &|| false).unwrap();
    {
        let s = gate.0.lock().unwrap();
        assert_eq!(s.active, 2);
        assert!(!s.available(Access::Read, false));
        assert!(!s.available(Access::None, true));
    }
    drop(dcg);
    drop(plain);
    let update = gate.enter(Access::None, true, &|| false).unwrap();
    let cancelled = AtomicBool::new(false);
    let stopped = || cancelled.swap(true, Ordering::AcqRel);
    assert!(matches!(
        gate.enter(Access::Read, false, &stopped),
        Err(LgbmError::Cancelled)
    ));
    assert!(gate.0.lock().unwrap().queue.is_empty());
    drop(update);
    assert!(gate.enter(Access::Read, false, &|| false).is_ok());
}

#[test]
fn restore_private_and_shared_settings_on_failure_and_unwind() {
    let library = LgbmLibrary::load_default().unwrap();
    let api = &library.0;
    let current = unsafe {
        *api.images
            .lib
            .get::<unsafe extern "C" fn() -> i32>(b"omp_get_max_threads")
            .unwrap()
    };
    let set = unsafe {
        *api.images
            .lib
            .get::<unsafe extern "C" fn(i32)>(b"OMP_SET_NUM_THREADS")
            .unwrap()
    };
    let original = unsafe { current() };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), _> = Operation::SetDefault.run(api, 2, &|| false, || {
            unsafe { set(1) }
            assert_eq!(unsafe { current() }, 2);
            panic!("unwind after a native default change")
        });
    }));
    assert!(result.is_err());
    assert_eq!(unsafe { current() }, original);
    let failed: Result<(), _> = Operation::SetDefault.run(api, 2, &|| false, || {
        unsafe { set(4) }
        Err(LgbmError::Native("after setter".into()))
    });
    assert!(matches!(failed, Err(LgbmError::Native(_))));
    assert_eq!(unsafe { current() }, original);
    let _reader = DCG.enter(Access::None, false, &|| false).unwrap();
    assert_eq!(api.images.threads.effective(), original);
}

#[test]
fn cancellation_after_last_native_iteration_is_observed() {
    use crate::{Booster, Dataset};
    static STOP: AtomicBool = AtomicBool::new(false);
    extern "C" fn last(_: crate::ffi::BoosterHandle, _: *mut i32) -> i32 {
        STOP.store(true, Ordering::Release);
        0
    }
    let mut lib = LgbmLibrary::load_default().unwrap();
    Arc::get_mut(&mut lib.0).unwrap().booster_update_one_iter = last;
    let params = TrainParams {
        num_threads: 1,
        num_boost_round: 1,
        min_data_in_leaf: 2,
        ..Default::default()
    };
    let x: Vec<_> = (0..64).map(|i| (i % 8) as f32).collect();
    let train = Dataset::build_with_library(&lib, &x, &x, None, None, 1, &params, None).unwrap();
    let result = Booster::train_on_datasets(train, None, &params, || STOP.load(Ordering::Acquire));
    assert!(matches!(result, Err(LgbmError::Cancelled)));
    assert!(STOP.load(Ordering::Acquire));
}

#[test]
fn cold_reload_repairs_both_stale_defaults_before_entering_lightgbm() {
    use crate::{Booster, ffi::BoosterHandle};
    use std::ffi::c_char;
    use std::sync::{OnceLock, atomic::AtomicI32};
    type Load = unsafe extern "C" fn(*const c_char, *mut i32, *mut BoosterHandle) -> i32;
    type Width = unsafe extern "C" fn() -> i32;
    static NATIVE: OnceLock<(Load, Width)> = OnceLock::new();
    static OBSERVED: AtomicI32 = AtomicI32::new(0);
    unsafe extern "C" fn load(raw: *const c_char, count: *mut i32, out: *mut BoosterHandle) -> i32 {
        let Some((call, width)) = NATIVE.get() else {
            return -1;
        };
        // SAFETY: capture the selection immediately before forwarding all arguments.
        OBSERVED.store(unsafe { width() }, Ordering::Release);
        unsafe { call(raw, count, out) }
    }
    let mut library = LgbmLibrary::load_default().unwrap();
    let api = Arc::get_mut(&mut library.0).unwrap();
    // SAFETY: verified v4.6.0 signatures. Only seed the residue with exclusive access.
    let set = unsafe {
        *api.images
            .lib
            .get::<unsafe extern "C" fn(i32)>(b"OMP_SET_NUM_THREADS")
            .unwrap()
    };
    let get = unsafe { *api.images.lib.get::<Width>(b"OMP_NUM_THREADS").unwrap() };
    NATIVE
        .set((api.booster_load_model_from_string, get))
        .unwrap();
    api.booster_load_model_from_string = load;
    let raw = include_str!("../../tests/fixtures/rank-width-1.txt");
    let mut reference = None;
    for (old, width) in [(1, 4), (4, 1)] {
        {
            let _exclusive = DCG.enter(Access::None, true, &|| false).unwrap();
            unsafe { set(old) }
            assert_eq!(unsafe { get() }, old);
        }
        let (model, count) =
            Booster::load_cancellable(&library, raw, Some(width), &|| false).unwrap();
        assert_eq!(OBSERVED.load(Ordering::Acquire), width as i32);
        assert_eq!(count, 2);
        let x = [0.0; 256];
        let bits: Vec<_> = model
            .predict_row_major_f32_with_threads(&x, 64, 4, count, Some(width))
            .unwrap()
            .into_iter()
            .map(f64::to_bits)
            .collect();
        assert_eq!(reference.get_or_insert_with(|| bits.clone()), &bits);
        assert!(matches!(
            model.save_cancellable(count, &|| true),
            Err(LgbmError::Cancelled)
        ));
        assert!(matches!(
            model.predict_cancellable(&x, 64, 4, count, Some(width), &|| true),
            Err(LgbmError::Cancelled)
        ));
    }
    assert!(matches!(
        Booster::load_cancellable(&library, raw, Some(1), &|| true),
        Err(LgbmError::Cancelled)
    ));
    assert!(matches!(
        Booster::load_cancellable(&library, "bad", Some(1), &|| false),
        Err(LgbmError::Native(_))
    ));
    assert_eq!(
        Booster::load_cancellable(&library, raw, Some(1), &|| false)
            .unwrap()
            .1,
        2
    );
}

#[test]
fn two_readers_use_independent_openmp_teams_at_the_same_time() {
    use std::ffi::c_void;
    use std::sync::{atomic::AtomicI32, mpsc};
    type Get = unsafe extern "C" fn() -> i32;
    type Parallel = unsafe extern "C" fn(unsafe extern "C" fn(*mut c_void), *mut c_void, u32, u32);
    struct Witness {
        size: Get,
        calls: AtomicI32,
        observed: AtomicI32,
    }
    unsafe extern "C" fn record(arg: *mut c_void) {
        // SAFETY: the parent owns the witness until this synchronous region joins.
        let w = unsafe { &*arg.cast::<Witness>() };
        w.observed.store(unsafe { (w.size)() }, Ordering::Relaxed);
        w.calls.fetch_add(1, Ordering::Relaxed);
    }
    let library = LgbmLibrary::load_default().unwrap();
    let api = &library.0;
    // SAFETY: both symbols are verified when loading the runtime.
    let parallel = unsafe { *api.images.lib.get::<Parallel>(b"GOMP_parallel").unwrap() };
    let size = unsafe { *api.images.lib.get::<Get>(b"omp_get_num_threads").unwrap() };
    let (tx1, rx1) = mpsc::channel();
    let (tx2, rx2) = mpsc::channel();
    std::thread::scope(|s| {
        for (width, tx, rx) in [(1, tx1, rx2), (4, tx2, rx1)] {
            s.spawn(move || {
                Operation::ReadDefault
                    .run(api, width, &|| false, || {
                        tx.send(()).unwrap();
                        rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        assert_eq!(api.images.threads.effective(), width);
                        let w = Witness {
                            size,
                            calls: AtomicI32::new(0),
                            observed: AtomicI32::new(0),
                        };
                        // The same runtime and selection are used by LightGBM's parallel loops.
                        unsafe {
                            parallel(
                                record,
                                std::ptr::from_ref(&w).cast_mut().cast(),
                                width as u32,
                                0,
                            )
                        };
                        assert_eq!(w.observed.load(Ordering::Relaxed), width);
                        assert_eq!(w.calls.load(Ordering::Relaxed), width);
                        Ok(())
                    })
                    .unwrap();
            });
        }
    });
}
