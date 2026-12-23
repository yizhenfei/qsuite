use crate::CombineError;
use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

/// An external thread budget held until the training invocation returns.
/// Grow only with immediately idle threads, and release excess capacity on shrink.
/// Return at least the smaller of the old grant and the target. Never revoke
/// threads in use. A fixed budget returns None to keep its initial width.
pub trait CombineThreadLease {
    fn resize(&mut self, target: usize) -> Option<usize>;
}

impl CombineThreadLease for () {
    fn resize(&mut self, _: usize) -> Option<usize> {
        None
    }
}

impl<T: CombineThreadLease> CombineThreadLease for Option<T> {
    fn resize(&mut self, target: usize) -> Option<usize> {
        self.as_mut()?.resize(target)
    }
}

/// Memory bounds the number of resident folds. The OpenMP width is fixed once
/// for the shard. Only newly admitted folds may use more concurrent seeds.
pub(super) struct FoldBudget {
    pub max_folds: usize,
    pub seeds: usize,
    pub booster_threads: usize,
    pub threads: usize,
}

impl FoldBudget {
    pub fn run<Job: Send, Output: Send>(
        &self,
        total: usize,
        lease: &mut dyn CombineThreadLease,
        stopped: impl Fn() -> bool + Sync,
        mut build: impl FnMut(usize, usize) -> Result<Job, CombineError>,
        execute: impl Fn(Job, usize, &(dyn Fn() -> bool + Sync)) -> Result<Output, CombineError> + Sync,
        mut commit: impl FnMut(Output) -> Result<(), CombineError>,
    ) -> Result<(), CombineError> {
        let abort = AtomicBool::new(false);
        let cancelled = || abort.load(Ordering::Acquire) || stopped();
        type Completion<T> = (usize, usize, std::thread::Result<Result<T, CombineError>>);
        let (tx, rx) = mpsc::channel::<Completion<Output>>();
        let mut pending = BTreeMap::new();
        let mut submitted = 0;
        let mut emitted = 0;
        let mut active = 0;
        let mut busy = 0usize;
        std::thread::scope(|scope| {
            let mut received = None;
            let result = (|| {
                while emitted < total {
                    super::check_stop(&stopped)?;
                    if let Some((idx, width, result)) =
                        received.take().or_else(|| rx.try_recv().ok())
                    {
                        busy -= width;
                        active -= 1;
                        let output = result.unwrap_or_else(|panic| {
                            abort.store(true, Ordering::Release);
                            resume_unwind(panic)
                        })?;
                        if active == 0 && submitted == total {
                            // Ordered commit and final report evaluation are serial.
                            lease.resize(1);
                        }
                        pending.insert(idx, output);
                        while let Some(out) = pending.remove(&emitted) {
                            commit(out)?;
                            emitted += 1;
                        }
                        continue;
                    }
                    // Release the tail of the lease as the last folds finish.
                    let openings = (self.max_folds - active).min(total - submitted);
                    let target = busy.saturating_add(
                        openings
                            .saturating_mul(self.seeds)
                            .saturating_mul(self.booster_threads),
                    );
                    let grant = lease.resize(target).unwrap_or(self.threads);
                    if grant < busy.max(self.booster_threads) {
                        return Err(CombineError::InvalidConfig(
                            "combine thread lease revoked active capacity".into(),
                        ));
                    }
                    let available = grant - busy;
                    let slots = available / self.booster_threads;
                    if openings == 0 || slots == 0 {
                        // Recheck idle capacity during a long fold even when
                        // the initial grant could only run one.
                        received = rx.recv_timeout(Duration::from_millis(100)).ok();
                        continue;
                    }
                    let seeds = (slots / openings).clamp(1, self.seeds);
                    let width = seeds * self.booster_threads;
                    let idx = submitted;
                    let job = build(idx, available)?;
                    let tx = tx.clone();
                    let execute = &execute;
                    let cancelled = &cancelled;
                    scope.spawn(move || {
                        // Always wake the dispatcher, including on a worker panic.
                        let result =
                            catch_unwind(AssertUnwindSafe(|| execute(job, seeds, cancelled)));
                        let _ = tx.send((idx, width, result));
                    });
                    submitted += 1;
                    active += 1;
                    busy += width;
                }
                Ok(())
            })();
            abort.store(true, Ordering::Release);
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Ramp(Vec<usize>);

    impl CombineThreadLease for Ramp {
        fn resize(&mut self, target: usize) -> Option<usize> {
            self.0.push(target);
            Some(target.min(if self.0.len() < 3 { 1 } else { 3 }))
        }
    }

    #[test]
    fn one_thread_start_admits_a_second_fold_before_the_first_finishes() {
        let mut lease = Some(Ramp(Vec::new()));
        let (tx, rx) = mpsc::channel();
        let second_finished = Mutex::new(rx);
        let mut built = Vec::new();
        let mut committed = Vec::new();
        FoldBudget {
            max_folds: 2,
            seeds: 3,
            booster_threads: 1,
            threads: 1,
        }
        .run(
            2,
            &mut lease,
            || false,
            |idx, spare| {
                built.push((idx, spare));
                Ok(idx)
            },
            |idx, seeds, _| {
                if idx == 0 {
                    second_finished
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                } else {
                    tx.send(()).unwrap();
                }
                Ok((idx, seeds))
            },
            |item| {
                committed.push(item);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(built, [(0, 1), (1, 2)]);
        assert_eq!(committed, [(0, 1), (1, 2)]);
        let targets = lease.unwrap().0;
        assert_eq!(&targets[..3], &[6, 4, 4]);
        assert_eq!(targets.last(), Some(&1));
    }

    #[test]
    fn insufficient_grant_fails_instead_of_waiting_for_a_nonexistent_worker() {
        let result = FoldBudget {
            max_folds: 2,
            seeds: 1,
            booster_threads: 2,
            threads: 2,
        }
        .run(
            2,
            &mut Ramp(Vec::new()),
            || false,
            |_, _| panic!("not enough capacity to build"),
            |_: (), _, _| panic!("not enough capacity to train"),
            |_: ()| panic!("nothing to commit"),
        );
        assert!(
            matches!(result, Err(CombineError::InvalidConfig(message)) if message.contains("thread lease"))
        );
    }

    #[test]
    fn memory_bound_caps_live_folds_and_a_worker_error_stops_siblings() {
        let (started, rx) = mpsc::channel();
        let rx = Mutex::new(rx);
        let mut built = Vec::new();
        let result = FoldBudget {
            max_folds: 2,
            seeds: 2,
            booster_threads: 2,
            threads: 64,
        }
        .run(
            8,
            &mut (),
            || false,
            |idx, _| {
                built.push(idx);
                Ok(idx)
            },
            |idx, seeds, cancelled| {
                assert_eq!(seeds, 2);
                if idx == 0 {
                    started.send(()).unwrap();
                    let start = std::time::Instant::now();
                    while !cancelled() && start.elapsed() < Duration::from_secs(10) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert!(cancelled());
                    return Err(CombineError::Cancelled);
                }
                rx.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                Err(CombineError::Data("failure in fold 2".to_owned()))
            },
            |_: ()| panic!("no fold is complete"),
        );
        assert!(matches!(result, Err(CombineError::Data(s)) if s == "failure in fold 2"));
        assert_eq!(built, [0, 1]);
    }
}
