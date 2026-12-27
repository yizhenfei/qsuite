use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub fn evaluate_batch<T: Send, U: Send>(
    jobs: Vec<T>,
    max_concurrency: usize,
    evaluate: impl Fn(T) -> U + Sync,
) -> Vec<U> {
    if jobs.is_empty() {
        return Vec::new();
    }
    let workers = max_concurrency.min(jobs.len()).max(1);
    let next = AtomicUsize::new(0);
    let jobs: Vec<_> = jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
    let mut results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut results = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(job) = jobs.get(index) else {
                            break;
                        };
                        let job = job.lock().expect("job slot").take().expect("unclaimed job");
                        results.push((index, evaluate(job)));
                    }
                    results
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("evaluation worker"))
            .collect::<Vec<_>>()
    });
    results.sort_unstable_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}

pub fn default_compute_threads() -> usize {
    thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(2)
        .saturating_sub(1)
        .max(1)
}

#[derive(Default, Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct BatchPoolStats {
    pub active_workers: usize,
    pub wall_ms: u64,
    pub worker_busy_sum_ms: u64,
    pub queue_wait_sum_ms: u64,
    pub queue_wait_max_ms: u64,
    pub tail_idle_ms: u64,
}

type Work = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Queue {
    batches: VecDeque<(u64, VecDeque<Work>)>,
    next_batch_id: u64,
    closing: bool,
    worker_limit: Option<usize>,
}

#[derive(Default)]
struct Shared {
    busy: AtomicUsize,
    queue: Mutex<Queue>,
    ready: Condvar,
}

impl Shared {
    fn next(&self, index: usize) -> Option<Work> {
        let mut queue = self.queue.lock().unwrap();
        loop {
            if (queue.closing
                || queue
                    .worker_limit
                    .is_none_or(|limit| index < limit && self.busy.load(Ordering::Relaxed) < limit))
                && let Some((batch_id, mut batch)) = queue.batches.pop_front()
            {
                let item = batch.pop_front();
                if !batch.is_empty() {
                    queue.batches.push_back((batch_id, batch));
                }
                self.busy.fetch_add(1, Ordering::Relaxed);
                return item;
            }
            if queue.closing {
                return None;
            }
            queue = self.ready.wait(queue).unwrap();
        }
    }
}

#[derive(Default, Copy, Clone)]
pub struct BatchMeter {
    pub wall: Duration,
    pub busy: Duration,
    pub queue: Duration,
}
thread_local! {
    static METER:std::cell::Cell<BatchMeter>=std::cell::Cell::new(BatchMeter::default());
    static POOL_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
pub struct ComputePool {
    shared: Arc<Shared>,
    pub(crate) reserved_bytes: Arc<AtomicUsize>,
    pub(crate) active_returns: crate::eval_batch::ForwardRegistry,
    workers: Vec<JoinHandle<()>>,
}

impl ComputePool {
    pub fn new(threads: usize) -> Self {
        assert!(threads > 0);
        let mut pool = Self {
            shared: Arc::default(),
            reserved_bytes: Arc::default(),
            active_returns: Default::default(),
            workers: Vec::with_capacity(threads),
        };
        for index in 0..threads {
            let shared = pool.shared.clone();
            pool.workers.push(thread::spawn(move || {
                POOL_THREAD.set(true);
                while let Some(item) = shared.next(index) {
                    let _ = catch_unwind(AssertUnwindSafe(item));
                    let _queue = shared.queue.lock().unwrap();
                    shared.busy.fetch_sub(1, Ordering::Relaxed);
                    shared.ready.notify_all();
                }
            }));
        }
        pool
    }
    /// A pool worker must not wait on resources held by a job queued behind it.
    pub fn is_worker_thread() -> bool {
        POOL_THREAD.get()
    }
    pub fn busy_threads(&self) -> usize {
        self.shared.busy.load(Ordering::Relaxed)
    }
    pub fn effective_threads(&self) -> usize {
        self.shared
            .queue
            .lock()
            .unwrap()
            .worker_limit
            .unwrap_or(self.num_threads())
    }
    pub fn take_batch_meter() -> BatchMeter {
        METER.with(std::cell::Cell::take)
    }
    pub fn peek_batch_meter() -> BatchMeter {
        METER.with(std::cell::Cell::get)
    }
    pub fn set_worker_limit(&self, limit: usize) {
        self.set_execution_budget(limit.max(1), 0);
    }

    /// Update the shared budget and reserve idle slots for an external engine
    /// atomically with dequeuing pool work. A full lease pauses new jobs.
    pub fn set_execution_budget(&self, available: usize, desired_external: usize) -> usize {
        let mut queue = self.shared.queue.lock().unwrap();
        let total = available.min(self.num_threads());
        let grant = desired_external.min(total.saturating_sub(self.busy_threads()));
        queue.worker_limit = Some(total - grant);
        self.shared.ready.notify_all();
        grant
    }
    pub fn num_threads(&self) -> usize {
        self.workers.len()
    }

    pub fn evaluate<T: Send + 'static, U: Send + 'static>(
        &self,
        jobs: Vec<T>,
        evaluate: impl Fn(T) -> U + Send + Sync + 'static,
    ) -> (Vec<U>, BatchPoolStats) {
        self.run_batch(jobs, evaluate, None, None)
    }

    pub fn evaluate_cancellable<T: Send + 'static, U: Send + 'static>(
        &self,
        jobs: Vec<T>,
        stop: &AtomicBool,
        evaluate: impl Fn(T, &AtomicBool) -> U + Send + Sync + 'static,
    ) -> (Vec<U>, BatchPoolStats) {
        self.evaluate_cancellable_with_progress(jobs, stop, None, evaluate)
    }

    pub fn evaluate_cancellable_with_progress<T: Send + 'static, U: Send + 'static>(
        &self,
        jobs: Vec<T>,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(usize, usize)>,
        evaluate: impl Fn(T, &AtomicBool) -> U + Send + Sync + 'static,
    ) -> (Vec<U>, BatchPoolStats) {
        let flag = Arc::new(AtomicBool::new(stop.load(Ordering::Acquire)));
        let shared = flag.clone();
        self.run_batch(
            jobs,
            move |job| evaluate(job, &shared),
            Some((stop, &flag)),
            on_progress,
        )
    }

    fn run_batch<T: Send + 'static, U: Send + 'static>(
        &self,
        jobs: Vec<T>,
        evaluate: impl Fn(T) -> U + Send + Sync + 'static,
        cancellation: Option<(&AtomicBool, &AtomicBool)>,
        mut on_progress: Option<&mut dyn FnMut(usize, usize)>,
    ) -> (Vec<U>, BatchPoolStats) {
        let count = jobs.len();
        if count == 0 {
            return (vec![], BatchPoolStats::default());
        }
        let evaluate = Arc::new(evaluate);
        let (tx, rx) = mpsc::channel();
        let batch = jobs
            .into_iter()
            .enumerate()
            .map(|(index, job)| {
                let tx = tx.clone();
                let evaluate = evaluate.clone();
                Box::new(move || {
                    let start = Instant::now();
                    let result = catch_unwind(AssertUnwindSafe(move || evaluate(job)));
                    let _ = tx.send((index, result, start, start.elapsed()));
                }) as Work
            })
            .collect();
        drop(tx);
        drop(evaluate);
        let start = Instant::now();
        let batch_id = {
            let mut queue = self.shared.queue.lock().unwrap();
            queue.next_batch_id = queue.next_batch_id.wrapping_add(1);
            let id = queue.next_batch_id;
            queue.batches.push_back((id, batch));
            id
        };
        self.shared.ready.notify_all();
        let mut busy = Duration::ZERO;
        let mut queue_wait = Duration::ZERO;
        let mut max_wait = Duration::ZERO;
        let mut results = Vec::with_capacity(count);
        let mut last_progress_at: Option<Instant> = None;
        let mut drained_cancelled = false;
        while results.len() < count {
            let (index, result, started, elapsed) = if let Some((stop, flag)) = cancellation {
                if stop.load(Ordering::Acquire) {
                    flag.store(true, Ordering::Release);
                    if !drained_cancelled {
                        drained_cancelled = true;
                        let mut pending = VecDeque::new();
                        {
                            let mut queue = self.shared.queue.lock().unwrap();
                            queue.batches.retain_mut(|(id, items)| {
                                if *id == batch_id {
                                    pending.append(items);
                                    false
                                } else {
                                    true
                                }
                            });
                        }
                        for work in pending {
                            work();
                        }
                    }
                }
                match rx.recv_timeout(Duration::from_millis(5)) {
                    Ok(result) => result,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            } else {
                let Ok(result) = rx.recv() else { break };
                result
            };
            let wait = started.saturating_duration_since(start);
            queue_wait += wait;
            max_wait = max_wait.max(wait);
            busy += elapsed;
            results.push((index, result));
            let cancelled = cancellation.is_some_and(|(stop, flag)| {
                stop.load(Ordering::Acquire) || flag.load(Ordering::Acquire)
            });
            if !cancelled && let Some(cb) = on_progress.as_deref_mut() {
                let done = results.len();
                let now = Instant::now();
                if done == 1
                    || done == count
                    || last_progress_at.is_none_or(|prev| {
                        now.saturating_duration_since(prev) >= Duration::from_millis(250)
                    })
                {
                    last_progress_at = Some(now);
                    cb(done, count);
                }
            }
        }
        assert_eq!(results.len(), count);
        let wall = start.elapsed();
        METER.with(|cell| {
            let mut m = cell.get();
            m.wall += wall;
            m.busy += busy;
            m.queue += queue_wait;
            cell.set(m)
        });
        let wall_ms = wall.as_millis() as u64;
        let worker_busy_sum_ms = busy.as_millis() as u64;
        let active_workers = self.num_threads().min(count);
        let tail_idle_ms = wall_ms
            .saturating_mul(active_workers as u64)
            .saturating_sub(worker_busy_sum_ms);
        results.sort_unstable_by_key(|r| r.0);
        let values = results
            .into_iter()
            .map(|(_, result)| result.unwrap_or_else(|p| resume_unwind(p)))
            .collect();
        (
            values,
            BatchPoolStats {
                active_workers,
                wall_ms,
                worker_busy_sum_ms,
                queue_wait_sum_ms: queue_wait.as_millis() as u64,
                queue_wait_max_ms: max_wait.as_millis() as u64,
                tail_idle_ms,
            },
        )
    }
}

impl Drop for ComputePool {
    fn drop(&mut self) {
        self.shared.queue.lock().unwrap().closing = true;
        self.shared.ready.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
#[cfg(test)]
mod batch_tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn worker_limit_preserves_results_and_can_recover() {
        let pool = ComputePool::new(4);
        pool.set_worker_limit(0);
        let (out, _) = pool.evaluate((0..80).collect(), |i| (i, std::thread::current().id()));
        assert!(
            out.iter()
                .enumerate()
                .all(|(n, (i, id))| n == *i && *id == out[0].1)
        );
        pool.set_worker_limit(4);
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let (out, _) = pool.evaluate(vec![(); 4], move |()| {
            barrier.wait();
            std::thread::current().id()
        });
        assert_eq!(out.iter().collect::<HashSet<_>>().len(), 4);
    }

    #[test]
    fn worker_pool_bounds_threads_and_returns_results_in_job_order() {
        let jobs: Vec<_> = (0..24).collect();
        for max_concurrency in [1, 2] {
            let threads = Mutex::new(HashSet::new());
            let results = evaluate_batch(jobs.clone(), max_concurrency, |job| {
                threads.lock().unwrap().insert(std::thread::current().id());
                job * job
            });
            assert_eq!(
                results,
                jobs.iter().map(|job| job * job).collect::<Vec<_>>()
            );
            assert!((1..=max_concurrency).contains(&threads.into_inner().unwrap().len()));
        }
    }

    #[test]
    fn shared_pool_is_bounded_and_survives_a_panicking_batch() {
        let pool = ComputePool::new(2);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let (threads, stats) = pool.evaluate(vec![1, 2, 3], move |n| {
            if n < 3 {
                barrier.wait();
            }
            thread::current().id()
        });
        let ids: HashSet<_> = threads.into_iter().collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(stats.active_workers, 2);
        assert!(stats.queue_wait_max_ms <= stats.wall_ms);
        assert!(stats.queue_wait_sum_ms >= stats.queue_wait_max_ms);
        assert_eq!(
            stats.tail_idle_ms,
            stats
                .wall_ms
                .saturating_mul(2)
                .saturating_sub(stats.worker_busy_sum_ms)
        );
        thread::scope(|scope| {
            let failed = scope.spawn(|| pool.evaluate(vec![0, 1], |i| assert_ne!(i, 0)));
            let (values, _) = pool.evaluate((0..32).collect(), |i| (i, thread::current().id()));
            assert!(failed.join().is_err());
            for (i, (value, id)) in values.into_iter().enumerate() {
                assert_eq!(value, i);
                assert!(ids.contains(&id));
            }
        });
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let (after, _) = pool.evaluate(vec![1, 2], move |_| {
            barrier.wait();
            thread::current().id()
        });
        assert_eq!(after.into_iter().collect::<HashSet<_>>(), ids);
    }

    #[test]
    fn waiting_batches_take_turns_at_item_boundaries() {
        let pool = ComputePool::new(1);
        let (started, wait) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        let (tx, rx) = mpsc::channel();
        thread::scope(|scope| {
            let pool = &pool;
            let first = tx.clone();
            scope.spawn(move || {
                pool.evaluate(vec![1, 2, 3, 4], move |item| {
                    if item == 1 {
                        started.send(()).unwrap();
                        gate.lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }
                    first.send(item).unwrap();
                })
            });
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            scope.spawn(move || pool.evaluate(vec![5, 6], move |item| tx.send(item).unwrap()));
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.shared.queue.lock().unwrap().batches.len() != 2 {
                assert!(Instant::now() < deadline);
                thread::yield_now();
            }
            release.send(()).unwrap();
        });
        assert_eq!(rx.into_iter().collect::<Vec<_>>(), [1, 2, 5, 3, 6, 4]);
    }

    #[test]
    fn progress_callback_reports_first_throttled_and_last_items_monotonically() {
        let pool = ComputePool::new(1);
        let stop = AtomicBool::new(false);
        let mut updates = Vec::new();
        let (values, _) = pool.evaluate_cancellable_with_progress(
            vec![1, 2, 3, 4],
            &stop,
            Some(&mut |done, total| updates.push((done, total))),
            |item, _| {
                if item == 3 {
                    thread::sleep(Duration::from_millis(270));
                }
                item
            },
        );
        assert_eq!(values, [1, 2, 3, 4]);
        assert_eq!(updates.first(), Some(&(1, 4)));
        assert_eq!(updates.last(), Some(&(4, 4)));
        assert!(updates.contains(&(3, 4)));
        assert!(!updates.contains(&(2, 4)));
        assert!(updates.windows(2).all(|w| w[0].0 < w[1].0 && w[1].1 == 4));
    }

    #[test]
    fn progress_callback_stops_after_cancellation() {
        let pool = ComputePool::new(1);
        let stop = AtomicBool::new(false);
        let stop_ref = &stop;
        let (first_reported, wait_first) = mpsc::channel();
        let wait_first = Mutex::new(wait_first);
        let mut updates = Vec::new();
        let (values, _) = pool.evaluate_cancellable_with_progress(
            vec![1, 2, 3],
            stop_ref,
            Some(&mut |done, total| {
                updates.push((done, total));
                if done == 1 {
                    first_reported.send(()).unwrap();
                }
            }),
            move |item, flag| {
                if item == 2 {
                    wait_first
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    flag.store(true, Ordering::Release);
                }
                item
            },
        );
        assert_eq!(values, [1, 2, 3]);
        assert_eq!(updates, [(1, 3)]);
    }
}
