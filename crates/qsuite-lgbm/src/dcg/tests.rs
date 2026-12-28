use super::*;
use crate::ffi::{BoosterHandle, DatasetHandle};
use crate::{Booster, Dataset, LgbmLibrary, TrainParams};
use std::cell::Cell;
use std::ffi::{c_char, c_double, c_int};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;

const TIMEOUT: Duration = Duration::from_secs(5);

// Signal only once the thread has actually waited, independent of scheduling.
fn stop_check(queued: mpsc::Sender<()>, stop: &AtomicBool) -> impl Fn() -> bool {
    let checks = Cell::new(0);
    move || {
        if checks.get() == 1 {
            queued.send(()).unwrap();
        }
        checks.set(checks.get() + 1);
        stop.load(Ordering::Acquire)
    }
}

#[test]
fn parallel_readers_let_an_earlier_writer_go_first() {
    let gate = Gate::default();
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let first = gate.enter(Access::Read, false, &|| false).unwrap();
        let second = gate.enter(Access::Read, false, &|| false).unwrap();
        assert_eq!(gate.0.lock().unwrap().readers, 2);
        let (queued, waiting) = mpsc::channel();
        let (entered, order) = mpsc::channel();
        for access in [Access::Write, Access::Read] {
            let check = stop_check(queued.clone(), &stop);
            let entered = entered.clone();
            let gate = &gate;
            scope.spawn(move || {
                let _permit = gate.enter(access, false, &check).unwrap();
                entered.send(access).unwrap();
            });
            waiting.recv_timeout(TIMEOUT).unwrap();
        }
        drop(first);
        assert_eq!(gate.0.lock().unwrap().queue.len(), 2);
        drop(second);
        assert!(matches!(order.recv_timeout(TIMEOUT), Ok(Access::Write)));
        assert!(matches!(order.recv_timeout(TIMEOUT), Ok(Access::Read)));
    });
}

#[test]
fn shutdown_cancels_waiters_without_waiting_for_native_call() {
    let gate = Gate::default();
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let active = gate.enter(Access::Write, false, &|| false).unwrap();
        let (queued, waiting) = mpsc::channel();
        let (done, drained) = mpsc::channel();
        for access in [Access::Read, Access::Write] {
            let check = stop_check(queued.clone(), &stop);
            let gate = &gate;
            let done = done.clone();
            scope.spawn(move || {
                assert!(matches!(
                    gate.enter(access, false, &check),
                    Err(LgbmError::Cancelled)
                ));
                done.send(()).unwrap();
            });
        }
        waiting.recv_timeout(TIMEOUT).unwrap();
        waiting.recv_timeout(TIMEOUT).unwrap();
        stop.store(true, Ordering::Release);
        drained.recv_timeout(TIMEOUT).unwrap();
        drained.recv_timeout(TIMEOUT).unwrap();
        assert!(gate.0.lock().unwrap().queue.is_empty());
        drop(active);
    });
    assert!(gate.enter(Access::Write, false, &|| false).is_ok());
}

#[test]
fn a_cancelled_writer_lets_the_next_reader_join_an_active_reader() {
    let gate = Gate::default();
    let stop_writer = AtomicBool::new(false);
    let keep_reading = AtomicBool::new(false);
    thread::scope(|scope| {
        let active = gate.enter(Access::Read, false, &|| false).unwrap();
        let (queued, waiting) = mpsc::channel();
        let (acquired, reader) = mpsc::channel();
        let writer_check = stop_check(queued.clone(), &stop_writer);
        let gate = &gate;
        scope.spawn(move || {
            assert!(matches!(
                gate.enter(Access::Write, false, &writer_check),
                Err(LgbmError::Cancelled)
            ));
        });
        waiting.recv_timeout(TIMEOUT).unwrap();
        let reader_check = stop_check(queued, &keep_reading);
        scope.spawn(move || {
            let _reader = gate.enter(Access::Read, false, &reader_check).unwrap();
            acquired.send(gate.0.lock().unwrap().readers).unwrap();
        });
        waiting.recv_timeout(TIMEOUT).unwrap();
        stop_writer.store(true, Ordering::Release);
        assert_eq!(reader.recv_timeout(TIMEOUT).unwrap(), 2);
        drop(active);
    });
}

// Replace just the probed C entry point. Record its actual protection and
// inject a native error there, with no assertions or unwinding across FFI.
thread_local! {
    static OBSERVED: Cell<Option<(usize, bool)>> = const { Cell::new(None) };
}

fn fail() -> c_int {
    OBSERVED.set(DCG.0.try_lock().ok().map(|s| (s.readers, s.writing)));
    -1
}

extern "C" fn create(_: DatasetHandle, _: *const c_char, _: *mut BoosterHandle) -> c_int {
    fail()
}
extern "C" fn add(_: BoosterHandle, _: DatasetHandle) -> c_int {
    fail()
}
extern "C" fn update(_: BoosterHandle, _: *mut c_int) -> c_int {
    fail()
}
extern "C" fn eval(_: BoosterHandle, _: c_int, _: *mut c_int, _: *mut c_double) -> c_int {
    fail()
}

#[test]
fn native_calls_hold_only_the_required_permit_and_release_it_on_error() {
    use Objective::*;
    #[derive(Debug, Clone, Copy)]
    enum Site {
        Create,
        Add,
        Update,
        Eval,
    }
    for objective in [LambdaRank, RankXendcg, Regression, Huber] {
        let params = TrainParams {
            objective,
            num_threads: 1,
            min_data_in_leaf: 2,
            ..Default::default()
        };
        let x: Vec<_> = (0..64).map(|i| (i % 8) as f32).collect();
        let groups = objective.is_ranking().then_some([8; 8]);
        for site in [Site::Create, Site::Add, Site::Update, Site::Eval] {
            let mut library = LgbmLibrary::load_default().unwrap();
            let api = Arc::get_mut(&mut library.0).unwrap();
            match site {
                Site::Create => api.booster_create = create,
                Site::Add => api.booster_add_valid_data = add,
                Site::Update => api.booster_update_one_iter = update,
                Site::Eval => api.booster_get_eval = eval,
            }
            let dataset = |reference| {
                Dataset::build_with_library(
                    &library,
                    &x,
                    &x,
                    None,
                    groups.as_ref().map(|g| g.as_slice()),
                    1,
                    &params,
                    reference,
                )
                .unwrap()
            };
            let train = dataset(None);
            let valid = dataset(Some(&train));
            let result = Booster::train_on_datasets(train, Some(valid), &params, || false);
            assert!(matches!(result, Err(LgbmError::Native(_))));
            let expected = match (objective, site) {
                (Regression | Huber, _) | (RankXendcg, Site::Update) => (0, false),
                (_, Site::Create | Site::Add) => (0, true),
                _ => (1, false),
            };
            assert_eq!(OBSERVED.take(), Some(expected), "{objective} {site:?}");
            let state = DCG.0.lock().unwrap();
            assert!(!state.writing && state.readers == 0 && state.queue.is_empty());
            assert_eq!(state.active, 0);
            assert!(!state.setting);
        }
    }
}
