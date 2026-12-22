use super::Result;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
pub struct SourceLimiter {
    limit: usize,
    interval: Duration,
    state: Mutex<(usize, Option<Instant>)>,
    wake: Condvar,
}
impl SourceLimiter {
    pub fn new(limit: usize, interval: Duration) -> Self {
        Self {
            limit: limit.max(1),
            interval,
            state: Mutex::new((0, None)),
            wake: Condvar::new(),
        }
    }
    pub fn acquire(&self) -> SourcePermit<'_> {
        self.acquire_until(&AtomicBool::new(false))
            .expect("uninterrupted acquisition")
    }
    fn acquire_until(&self, cancel: &AtomicBool) -> Option<SourcePermit<'_>> {
        let mut state = self.state.lock().unwrap();
        loop {
            if cancel.load(Ordering::Acquire) {
                return None;
            }
            if state.0 >= self.limit {
                state = self.wake.wait(state).unwrap();
                continue;
            }
            if let Some(wait) = state
                .1
                .and_then(|t| self.interval.checked_sub(t.elapsed()))
                .filter(|d| !d.is_zero())
            {
                state = self
                    .wake
                    .wait_timeout(state, wait.min(Duration::from_millis(100)))
                    .unwrap()
                    .0;
                continue;
            }
            state.0 += 1;
            state.1 = Some(Instant::now());
            return Some(SourcePermit(self));
        }
    }
}
pub struct SourcePermit<'a>(&'a SourceLimiter);
impl Drop for SourcePermit<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().0 -= 1;
        self.0.wake.notify_all()
    }
}
pub const BAOSTOCK_MAX_CONCURRENCY: usize = 2;
#[derive(Debug, Clone)]
pub struct BatchConfig {
    pub workers: usize,
    pub source_limits: BTreeMap<String, usize>,
    pub source_intervals: BTreeMap<String, Duration>,
    pub max_retries: u32,
}
impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            workers: 4,
            source_limits: BTreeMap::from([
                (crate::BAOSTOCK_HOST.into(), BAOSTOCK_MAX_CONCURRENCY),
                (crate::SINA_VIP_HOST.into(), 3),
                (crate::JQKA_HOST.into(), 3),
                (crate::EM_WEB_HOST.into(), 2),
                (crate::EM_FUND_F10_HOST.into(), 2),
            ]),
            source_intervals: [
                (crate::YUNHQ_HOST, crate::YUNHQ_MIN_INTERVAL_MS),
                (crate::JQKA_HOST, crate::JQKA_MIN_INTERVAL_MS),
                (crate::EM_WEB_HOST, crate::EM_WEB_MIN_INTERVAL_MS),
                (crate::EM_FUND_F10_HOST, crate::EM_FUND_F10_MIN_INTERVAL_MS),
                (crate::EM_FUND_HOST, 500),
                (crate::EM_DC_HOST, crate::EM_DC_MIN_INTERVAL_MS),
                (crate::TENCENT_HOST, crate::TENCENT_MIN_INTERVAL_MS),
                (crate::SOHU_HOST, crate::SOHU_MIN_INTERVAL_MS),
                (crate::SINA_VIP_HOST, crate::SINA_MIN_INTERVAL_MS),
                (crate::SINA_KLC_HOST, crate::SINA_KLC_MIN_INTERVAL_MS),
                (
                    crate::BAOSTOCK_HOST,
                    crate::resolved_baostock_min_interval_ms(),
                ),
            ]
            .into_iter()
            .map(|(host, ms)| (host.into(), Duration::from_millis(ms)))
            .collect(),
            max_retries: 2,
        }
    }
}
pub struct BatchTask<T> {
    pub source: String,
    pub key: String,
    pub payload: T,
}
#[derive(Debug)]
pub struct BatchFailure {
    pub key: String,
    pub source: String,
    pub detail: String,
}
#[derive(Debug, Default)]
pub struct BatchOutcome {
    pub succeeded: usize,
    pub skipped: usize,
    pub failed: Vec<BatchFailure>,
    pub cancelled: bool,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum TaskResult {
    Fetched,
    Skipped,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum BatchProgressStatus<'a> {
    Fetched,
    Skipped,
    Failed(&'a str),
}
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct BatchProgress<'a> {
    pub done: usize,
    pub total: usize,
    pub succeeded: usize,
    pub skipped: usize,
    pub failed: usize,
    pub source: &'a str,
    pub key: &'a str,
    pub status: BatchProgressStatus<'a>,
}
pub fn run_batch<T: Send>(
    config: &BatchConfig,
    tasks: Vec<BatchTask<T>>,
    cancel: Arc<AtomicBool>,
    run: impl Fn(&BatchTask<T>) -> Result<TaskResult> + Sync,
) -> BatchOutcome {
    run_batch_cached_with_progress(config, tasks, cancel, |_| false, run, |_| {})
}
pub fn run_batch_with_progress<T: Send>(
    config: &BatchConfig,
    tasks: Vec<BatchTask<T>>,
    cancel: Arc<AtomicBool>,
    run: impl Fn(&BatchTask<T>) -> Result<TaskResult> + Sync,
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    run_batch_cached_with_progress(config, tasks, cancel, |_| false, run, on_progress)
}

enum PopOutcome<T> {
    Task(BatchTask<T>),
    Wait,
    Done,
}

struct TaskQueue<T> {
    queues: Vec<(String, VecDeque<BatchTask<T>>)>,
    active: BTreeMap<String, usize>,
    cursor: usize,
}

impl<T> TaskQueue<T> {
    fn new(tasks: Vec<BatchTask<T>>) -> Self {
        let mut by_source: BTreeMap<String, usize> = BTreeMap::new();
        let mut queues: Vec<(String, VecDeque<BatchTask<T>>)> = Vec::new();
        for task in tasks {
            if let Some(&idx) = by_source.get(&task.source) {
                queues[idx].1.push_back(task);
            } else {
                let idx = queues.len();
                by_source.insert(task.source.clone(), idx);
                queues.push((task.source.clone(), VecDeque::from([task])));
            }
        }
        Self {
            queues,
            active: BTreeMap::new(),
            cursor: 0,
        }
    }

    fn pop_next(&mut self, limits: &BTreeMap<String, SourceLimiter>) -> PopOutcome<T> {
        let n = self.queues.len();
        if n == 0 {
            return PopOutcome::Done;
        }
        // Prefer a source with no active worker so slow hosts never head-of-line block fast hosts.
        for idle_only in [true, false] {
            for offset in 0..n {
                let idx = (self.cursor + offset) % n;
                let (source, queue) = &mut self.queues[idx];
                let active = self.active.get(source).copied().unwrap_or(0);
                if queue.is_empty() || active >= limits[source].limit || (idle_only && active != 0)
                {
                    continue;
                }
                let task = queue.pop_front().unwrap();
                *self.active.entry(source.clone()).or_default() += 1;
                self.cursor = (idx + 1) % n;
                return PopOutcome::Task(task);
            }
        }
        if self.queues.iter().all(|(_, q)| q.is_empty()) {
            PopOutcome::Done
        } else {
            PopOutcome::Wait
        }
    }

    fn finish_source(&mut self, source: &str) {
        *self.active.get_mut(source).unwrap() -= 1;
    }
}

pub(super) fn run_batch_cached_with_progress<T: Send>(
    config: &BatchConfig,
    tasks: Vec<BatchTask<T>>,
    cancel: Arc<AtomicBool>,
    cached: impl Fn(&BatchTask<T>) -> bool + Sync,
    run: impl Fn(&BatchTask<T>) -> Result<TaskResult> + Sync,
    on_progress: impl Fn(BatchProgress<'_>) + Sync,
) -> BatchOutcome {
    let total = tasks.len();
    let mut limits = BTreeMap::new();
    for task in &tasks {
        limits.entry(task.source.clone()).or_insert_with(|| {
            SourceLimiter::new(
                config.source_limits.get(&task.source).copied().unwrap_or(1),
                config
                    .source_intervals
                    .get(&task.source)
                    .copied()
                    .unwrap_or_default(),
            )
        });
    }
    let queue = Mutex::new(TaskQueue::new(tasks));
    let queue_wake = Condvar::new();
    let worker_count = if config.workers <= 1 {
        1
    } else {
        config
            .workers
            .max(
                limits
                    .values()
                    .fold(0usize, |sum, l| sum.saturating_add(l.limit)),
            )
            .min(32)
    };
    let outcome = Mutex::new(BatchOutcome::default());
    let finish = |source: &str| {
        queue.lock().unwrap().finish_source(source);
        queue_wake.notify_all();
    };
    let emit = |result: std::result::Result<TaskResult, String>, task: &BatchTask<T>| {
        let (done, succeeded, skipped, failed) = {
            let mut out = outcome.lock().unwrap();
            match &result {
                Ok(TaskResult::Skipped) => out.skipped += 1,
                Ok(TaskResult::Fetched) => out.succeeded += 1,
                Err(detail) => out.failed.push(BatchFailure {
                    source: task.source.clone(),
                    key: task.key.clone(),
                    detail: detail.clone(),
                }),
            }
            (
                out.succeeded + out.skipped + out.failed.len(),
                out.succeeded,
                out.skipped,
                out.failed.len(),
            )
        };
        let status = match &result {
            Ok(TaskResult::Fetched) => BatchProgressStatus::Fetched,
            Ok(TaskResult::Skipped) => BatchProgressStatus::Skipped,
            Err(detail) => BatchProgressStatus::Failed(detail.as_str()),
        };
        on_progress(BatchProgress {
            done,
            total,
            succeeded,
            skipped,
            failed,
            source: &task.source,
            key: &task.key,
            status,
        });
    };
    thread::scope(|scope| {
        for _ in 0..worker_count {
            scope.spawn(|| {
                while !cancel.load(Ordering::Acquire) {
                    let task = {
                        let mut guard = queue.lock().unwrap();
                        loop {
                            if cancel.load(Ordering::Acquire) {
                                return;
                            }
                            match guard.pop_next(&limits) {
                                PopOutcome::Task(task) => break task,
                                PopOutcome::Wait => {
                                    guard = queue_wake
                                        .wait_timeout(guard, Duration::from_millis(100))
                                        .unwrap()
                                        .0;
                                }
                                PopOutcome::Done => return,
                            }
                        }
                    };
                    if cached(&task) {
                        finish(&task.source);
                        emit(Ok(TaskResult::Skipped), &task);
                        continue;
                    }
                    let mut final_result = None;
                    for n in 0..=config.max_retries {
                        let Some(permit) = limits[&task.source].acquire_until(&cancel) else {
                            finish(&task.source);
                            return;
                        };
                        if cancel.load(Ordering::Acquire) {
                            drop(permit);
                            finish(&task.source);
                            return;
                        }
                        let result = run(&task);
                        drop(permit);
                        match result {
                            Ok(r) => {
                                final_result = Some(Ok(r));
                                break;
                            }
                            Err(e) if crate::is_baostock_blacklisted(&e) => {
                                cancel.store(true, Ordering::Release);
                                final_result = Some(Err(e.to_string()));
                                break;
                            }
                            Err(_) if n < config.max_retries => continue,
                            Err(e) => {
                                final_result = Some(Err(e.to_string()));
                                break;
                            }
                        }
                    }
                    finish(&task.source);
                    if let Some(res) = final_result {
                        emit(res, &task);
                    }
                }
            });
        }
    });
    let mut out = outcome.into_inner().unwrap();
    out.cancelled = cancel.load(Ordering::Acquire);
    out
}
