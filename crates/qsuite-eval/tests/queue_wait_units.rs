use qsuite_eval::ComputePool;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

// Make the shared wait visible at millisecond precision, even on a fast host.
fn hold_slot() -> Duration {
    let start = Instant::now();
    thread::sleep(Duration::from_millis(2));
    start.elapsed()
}

#[test]
fn each_queued_job_counts_the_same_occupied_slot() {
    let pool = ComputePool::new(1);
    let (held, stats) =
        pool.evaluate_cancellable(vec![0, 1, 2, 3], &AtomicBool::new(false), |job, _| {
            (job == 0).then(hold_slot)
        });
    let meter = ComputePool::take_batch_meter();
    let longest = Duration::from_millis(stats.queue_wait_max_ms);

    // Three siblings waited for job 0. Even after removing the longest wait,
    // the other two must each include the full interval measured inside job 0.
    assert!(meter.queue >= longest + held[0].unwrap() * 2);
    assert!(stats.queue_wait_sum_ms > stats.queue_wait_max_ms);
    assert!(stats.queue_wait_max_ms <= stats.wall_ms);
    assert_eq!(meter.queue.as_millis(), u128::from(stats.queue_wait_sum_ms));
}

#[test]
fn caller_meter_includes_cancelled_work_across_batches_and_resets_on_take() {
    let pool = Arc::new(ComputePool::new(1));
    let (_, first) = pool.evaluate(vec![0, 1, 2], |job| (job == 0).then(hold_slot));

    let stop = AtomicBool::new(false);
    let worker_pool = pool.clone();
    let (cancelled, second) = pool.evaluate_cancellable_with_progress(
        vec![0, 1, 2],
        &stop,
        Some(&mut |_, _| stop.store(true, Ordering::Release)),
        move |job, flag| {
            if job == 0 {
                // Keep both siblings queued until the first progress callback
                // cancels the batch and the caller drains them.
                worker_pool.set_execution_budget(0, 0);
                hold_slot();
            }
            flag.load(Ordering::Acquire)
        },
    );
    assert_eq!(cancelled, [false, true, true]);
    assert!(first.queue_wait_sum_ms > first.queue_wait_max_ms);
    assert!(second.queue_wait_sum_ms > second.queue_wait_max_ms);

    // The caller's meter retains the fractions discarded by each batch.
    let rounded = u128::from(first.queue_wait_sum_ms) + u128::from(second.queue_wait_sum_ms);
    let total = ComputePool::take_batch_meter().queue.as_millis();
    assert!((rounded..=rounded + 1).contains(&total));
    assert_eq!(ComputePool::take_batch_meter().queue, Duration::ZERO);
}
