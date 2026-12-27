use qsuite_eval::ComputePool;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[test]
fn evaluate_cancellable_exits_promptly_when_worker_limit_is_zero() {
    let pool = Arc::new(ComputePool::new(1));
    // Saturate the pool completely so no worker thread may dequeue new jobs.
    let granted = pool.set_execution_budget(1, 1);
    assert_eq!(granted, 1);
    assert_eq!(pool.effective_threads(), 0);

    let stop = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let pool_bg = pool.clone();
    let stop_bg = stop.clone();
    let handle = std::thread::spawn(move || {
        pool_bg.evaluate_cancellable(vec![10usize, 20, 30], &stop_bg, |item, flag| {
            if flag.load(Ordering::Acquire) {
                Err(item)
            } else {
                Ok(item)
            }
        })
    });

    std::thread::sleep(Duration::from_millis(20));
    stop.store(true, Ordering::Release);
    let (results, _) = handle.join().expect("worker join");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "saturated cancellation hung for {:?}",
        started.elapsed()
    );
    assert_eq!(results, vec![Err(10), Err(20), Err(30)]);
    let idle_deadline = Instant::now() + Duration::from_secs(2);
    while pool.busy_threads() != 0 && Instant::now() < idle_deadline {
        std::thread::yield_now();
    }
    assert_eq!(
        pool.busy_threads(),
        0,
        "pool busy_threads did not drain to 0 within 2s"
    );

    // Restoring execution budget allows normal batches to execute cleanly.
    pool.set_execution_budget(1, 0);
    let (ok, _) = pool.evaluate_cancellable(vec![1usize, 2], &AtomicBool::new(false), |x, _| x * 2);
    assert_eq!(ok, vec![2, 4]);
}
