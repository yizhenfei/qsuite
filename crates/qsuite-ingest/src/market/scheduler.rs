use super::Result;
use std::{
    collections::BTreeMap,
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
#[derive(Debug, Clone)]
pub struct BatchConfig {
    pub workers: usize,
    pub source_intervals: BTreeMap<String, Duration>,
    pub max_retries: u32,
}
impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            workers: 4,
            source_intervals: [
                (crate::YUNHQ_HOST, crate::YUNHQ_MIN_INTERVAL_MS),
                (crate::JQKA_HOST, crate::JQKA_MIN_INTERVAL_MS),
                (crate::EM_WEB_HOST, crate::EM_WEB_MIN_INTERVAL_MS),
                (crate::EM_FUND_F10_HOST, crate::EM_FUND_F10_MIN_INTERVAL_MS),
                (crate::EM_FUND_HOST, 500),
                (crate::EM_DC_HOST, 500),
                (crate::TENCENT_HOST, crate::TENCENT_MIN_INTERVAL_MS),
                (crate::SOHU_HOST, crate::SOHU_MIN_INTERVAL_MS),
                (crate::SINA_VIP_HOST, 1000),
                ("finance.sina.com.cn", 1000),
                (crate::BAOSTOCK_HOST, 100),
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
#[derive(Debug, Copy, Clone)]
pub enum TaskResult {
    Fetched,
    Skipped,
}
pub fn run_batch<T: Send>(
    config: &BatchConfig,
    tasks: Vec<BatchTask<T>>,
    cancel: Arc<AtomicBool>,
    run: impl Fn(&BatchTask<T>) -> Result<TaskResult> + Sync,
) -> BatchOutcome {
    run_batch_cached(config, tasks, cancel, |_| false, run)
}
pub(super) fn run_batch_cached<T: Send>(
    config: &BatchConfig,
    tasks: Vec<BatchTask<T>>,
    cancel: Arc<AtomicBool>,
    cached: impl Fn(&BatchTask<T>) -> bool + Sync,
    run: impl Fn(&BatchTask<T>) -> Result<TaskResult> + Sync,
) -> BatchOutcome {
    let mut limits = BTreeMap::new();
    for task in &tasks {
        limits.entry(task.source.clone()).or_insert_with(|| {
            SourceLimiter::new(
                1,
                config
                    .source_intervals
                    .get(&task.source)
                    .copied()
                    .unwrap_or_default(),
            )
        });
    }
    let tasks = Mutex::new(tasks.into_iter());
    let outcome = Mutex::new(BatchOutcome::default());
    thread::scope(|scope| {
        for _ in 0..config.workers.max(1) {
            scope.spawn(|| {
                while !cancel.load(Ordering::Acquire) {
                    let Some(task) = tasks.lock().unwrap().next() else {
                        break;
                    };
                    if cached(&task) {
                        outcome.lock().unwrap().skipped += 1;
                        continue;
                    }
                    for n in 0..=config.max_retries {
                        let Some(permit) = limits[&task.source].acquire_until(&cancel) else {
                            return;
                        };
                        if cancel.load(Ordering::Acquire) {
                            return;
                        }
                        let result = run(&task);
                        drop(permit);
                        let mut out = outcome.lock().unwrap();
                        match result {
                            Ok(TaskResult::Skipped) => out.skipped += 1,
                            Ok(TaskResult::Fetched) => out.succeeded += 1,
                            Err(_) if n < config.max_retries => continue,
                            Err(e) => out.failed.push(BatchFailure {
                                source: task.source.clone(),
                                key: task.key.clone(),
                                detail: e.to_string(),
                            }),
                        }
                        break;
                    }
                }
            });
        }
    });
    let mut out = outcome.into_inner().unwrap();
    out.cancelled = cancel.load(Ordering::Acquire);
    out
}
