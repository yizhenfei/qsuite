//! A busy market file is a pre-dispatch dependency. It consumes neither
//! execution retries nor the capacity alert threshold.
use super::{ProtoError, WorkerCluster, backend::resource_backoff};
use crate::store::timestamp;
use chrono::Utc;
use qsuite_storage::tasks::{MARKET_LOCK_WAIT, WaitReason};
use qsuite_store::{DataStore, StoreError};
use rusqlite::{OptionalExtension, params};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

const LIMIT: Duration = Duration::from_secs(30 * 60);

pub(crate) fn timeout() -> ProtoError {
    ProtoError::MarketLockTimeout(LIMIT.as_secs())
}

pub(crate) fn busy(cluster: &WorkerCluster) -> bool {
    // The authoritative bind reports I/O and validation errors as usual.
    matches!(
        DataStore::new(&cluster.root).with_market_read_lock(|| Ok(())),
        Err(StoreError::LockBusy(_))
    )
}

fn delay(attempt: u32, seed: u64) -> Duration {
    resource_backoff(Duration::from_millis(125), attempt, seed)
}

/// One probe per scheduler, regardless of the number of queued requests.
/// This is only an admission hint. Never choose a manifest here.
#[derive(Default, Clone, Copy)]
pub(crate) struct MarketGate {
    attempt: u32,
    pub(crate) retry_at: Option<Instant>,
}

impl MarketGate {
    pub(crate) fn probe(&mut self, cluster: &WorkerCluster) -> bool {
        if self.retry_at.is_some_and(|at| at > Instant::now()) {
            return false;
        }
        // Do not skip this based on a pre-transaction queue read. A submission
        // can land between that read and the atomic claim.
        if busy(cluster) {
            self.attempt = self.attempt.saturating_add(1);
            self.retry_at = Some(Instant::now() + delay(self.attempt, cluster.next_id()));
            return true;
        }
        *self = Self::default();
        false
    }

    pub(crate) fn cutoff(&self) -> Option<String> {
        self.retry_at.map(|_| timestamp(Utc::now() - LIMIT))
    }
}

pub(super) struct BindingWait<'a> {
    cluster: &'a WorkerCluster,
    task: (i64, i64),
    id: u64,
    deadline: Instant,
    attempt: u32,
}

impl<'a> BindingWait<'a> {
    pub(super) fn begin(cluster: &'a WorkerCluster, task: (i64, i64)) -> Result<Self, ProtoError> {
        // A queued wait or an interrupted attempt counts towards the same
        // deadline. Use monotonic time once this process takes over.
        let since: Option<String> = cluster
            .pool
            .read()
            .query_row(
                "SELECT created_at FROM task_events WHERE task_id=?1 AND event_kind='wait'
             AND detail_json=?2 ORDER BY event_id LIMIT 1",
                params![task.0, MARKET_LOCK_WAIT],
                |row| row.get(0),
            )
            .optional()
            .map_err(|err| ProtoError::Storage(err.to_string()))?;
        let elapsed = since
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .and_then(|t| Utc::now().signed_duration_since(t).to_std().ok())
            .unwrap_or_default();
        let id = cluster.next_id();
        // Some callers report supply before entering the backend. Keep the
        // original expiry and sequence but hide it until the last waiter exits.
        *cluster
            .scheduler
            .lock()
            .unwrap()
            .market_waits
            .entry(task)
            .or_default() += 1;
        cluster.scale_wake.notify_one();
        cluster.project_wait_detail(
            task,
            id,
            Some((WaitReason::Backoff, MARKET_LOCK_WAIT.into())),
        );
        Ok(Self {
            cluster,
            task,
            id,
            deadline: Instant::now() + LIMIT.saturating_sub(elapsed),
            attempt: 0,
        })
    }

    pub(super) async fn pause(
        &mut self,
        cancel: &mut watch::Receiver<bool>,
        stop: &AtomicBool,
        drain: &AtomicBool,
    ) -> Result<(), ProtoError> {
        let now = Instant::now();
        if now >= self.deadline {
            // A resumed wait can already be expired on its first poll.
            // Honor an accepted shutdown/cancel just as the select below does.
            if *cancel.borrow()
                || *self.cluster.closing.borrow()
                || stop.load(Ordering::Acquire)
                || drain.load(Ordering::Acquire)
            {
                return Err(ProtoError::Cancelled);
            }
            return Err(timeout());
        }
        self.attempt = self.attempt.saturating_add(1);
        let wake = self.deadline.min(now + delay(self.attempt, self.id));
        let mut closing = self.cluster.closing.subscribe();
        tokio::select! {
            biased;
            Ok(()) = async {cancel.wait_for(|v| *v).await.map(drop)} => Err(ProtoError::Cancelled),
            _ = closing.wait_for(|v| *v) => Err(ProtoError::Cancelled),
            _ = async {
                while !stop.load(Ordering::Acquire) && !drain.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            } => Err(ProtoError::Cancelled),
            _ = tokio::time::sleep_until(wake) => {
                if stop.load(Ordering::Acquire) || drain.load(Ordering::Acquire) {
                    Err(ProtoError::Cancelled)
                } else {
                    Ok(())
                }
            },
        }
    }
}

impl Drop for BindingWait<'_> {
    fn drop(&mut self) {
        self.cluster.project_wait(self.task, self.id, None);
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        let count = scheduler.market_waits.get_mut(&self.task).unwrap();
        *count -= 1;
        if *count == 0 {
            scheduler.market_waits.remove(&self.task);
            self.cluster.scale_wake.notify_one();
        }
    }
}
