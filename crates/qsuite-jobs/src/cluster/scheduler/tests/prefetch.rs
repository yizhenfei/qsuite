use super::*;
use std::sync::mpsc::channel;

#[test]
fn prefetch_overlaps_foreground_and_shares_supply_accounting() {
    let (_dir, c) = cluster();
    let (id, mut backend) = task_backend(&c);
    let (started, ready) = channel();
    let (resume, wait) = channel();
    let (finished, done) = channel();
    backend.with_prefetch(
        &AtomicBool::new(false),
        &mut |current| {
            current.report_supply(ComputeKind::RankCorrelation, 10, 10);
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            let demand = c.demand_snapshot();
            assert_eq!(demand.forecast_parallelism, 30);
            assert!(demand.work.iter().all(|item| item.task_id == Some(id)));
            current.report_supply(ComputeKind::RankCorrelation, 0, 0);
            resume.send(()).unwrap();
            true
        },
        &mut move |next, stop| {
            next.report_supply(ComputeKind::EvalSeeds, 20, 20);
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(3)).unwrap();
            next.report_supply(ComputeKind::EvalSeeds, 0, 0);
            finished.send(stop.load(Ordering::Acquire)).unwrap();
        },
    );
    assert!(!done.try_recv().unwrap());
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.);
}

#[test]
fn prefetch_stops_and_joins_on_foreground_error_or_panic() {
    let (_dir, c) = cluster();
    let mut backend = backend(&c);
    for unwind in [false, true] {
        let cancelled = AtomicBool::new(false);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            backend.with_prefetch(
                &AtomicBool::new(false),
                &mut |_| {
                    assert!(!unwind, "simulated foreground panic");
                    false
                },
                &mut |_, stop| {
                    let deadline = Instant::now() + Duration::from_secs(3);
                    while !stop.load(Ordering::Acquire) && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    cancelled.store(stop.load(Ordering::Acquire), Ordering::Release);
                },
            );
        }));
        assert_eq!(result.is_err(), unwind);
        assert!(cancelled.load(Ordering::Acquire));
    }
}

#[test]
fn prefetch_observes_the_outer_stop_while_joining() {
    let (_dir, c) = cluster();
    let mut backend = backend(&c);
    let stop = AtomicBool::new(false);
    let mut cancelled = false;
    backend.with_prefetch(&stop, &mut |_| true, &mut |_, local| {
        stop.store(true, Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(3);
        while !local.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        cancelled = local.load(Ordering::Acquire);
    });
    assert!(cancelled);
}

#[test]
fn prefetch_skips_cancelled_tasks_and_isolates_cache_failures() {
    let (_dir, c) = cluster();
    let mut backend = backend(&c);
    let mut current = 0;
    let mut attempts = 0;
    for stopped in [true, false] {
        backend.with_prefetch(
            &AtomicBool::new(stopped),
            &mut |_| {
                current += 1;
                true
            },
            &mut |_, _| {
                attempts += 1;
                panic!("simulated cache panic");
            },
        );
    }
    assert_eq!((current, attempts), (2, 1));
}

#[tokio::test]
async fn prefetch_leaves_foreground_buffer_space_without_waiting_for_admission() {
    let (_dir, c) = cluster();
    let (id, mut backend) = task_backend(&c);
    let mut current = batch(id, 900, Arc::new(Input::new(seeds(1), None).unwrap()));
    current.bytes = STREAM_BUFFER_WATERMARK;
    c.scheduler
        .lock()
        .unwrap()
        .submit(current, TaskPriority::Normal);
    let stop = Arc::new(AtomicBool::new(false));
    let run = tokio::task::spawn_blocking({
        let stop = stop.clone();
        move || {
            let mut result = None;
            backend.with_prefetch(&stop, &mut |_| true, &mut |next, cancel| {
                result = Some(next.execute_request(seeds(1), cancel));
            });
            result
        }
    });
    let outcome = timeout(Duration::from_secs(5), run).await;
    stop.store(true, Ordering::Release);
    assert!(matches!(
        outcome.unwrap().unwrap(),
        Some(Err(ProtoError::Cancelled))
    ));
    let scheduler = c.scheduler.lock().unwrap();
    assert_eq!(scheduler.batches.len(), 1);
    assert!(scheduler.fits(WorkloadId::SeedRun(id), STREAM_BUFFER_WATERMARK, true));
}
