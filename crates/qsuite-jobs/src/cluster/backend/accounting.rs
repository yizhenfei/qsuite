//! Per-request diagnostics and per-task deltas. No payloads, error text or
//! affinity/scope keys (which can contain user input) enter these metrics.
use super::*;
use rusqlite::Transaction;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Success,
    Worker(ErrorKind),
    Timeout,
    Disconnected,
    Cancelled,
    AcceptanceFailed,
    SendFailed,
}

impl Outcome {
    fn resource_rejected(self) -> bool {
        matches!(
            self,
            Self::Worker(
                ErrorKind::InsufficientMemory
                    | ErrorKind::InsufficientTemporaryDisk
                    | ErrorKind::ResourceBusy
                    | ErrorKind::DrainingRejected
            )
        )
    }
}

pub(super) struct RequestMetrics<'a> {
    worker: u64,
    session: &'a str,
    req_id: u64,
    kind: ComputeKind,
    range: Option<&'a Range<usize>>,
    tile: Option<&'a correlation::Tile>,
    requested_mb: Option<u64>,
    request_bytes: u64,
    round_trip_ms: u64,
}

impl<'a> RequestMetrics<'a> {
    pub(super) fn attempt(a: &'a Attempt, finished_at: Instant) -> Self {
        Self {
            worker: a.worker,
            session: &a.session_id,
            req_id: a.req_id,
            kind: a.kind,
            range: Some(&a.chunk.range),
            tile: a.tile.as_ref(),
            requested_mb: Some(a.requested_mb),
            request_bytes: a.request_bytes,
            round_trip_ms: (finished_at - a.started_at).as_millis() as u64,
        }
    }

    pub(super) fn finalize(
        worker: u64,
        session: &'a str,
        req_id: u64,
        request_bytes: u64,
        elapsed: Duration,
    ) -> Self {
        Self {
            worker,
            session,
            req_id,
            kind: ComputeKind::FinalizeRound,
            range: None,
            tile: None,
            requested_mb: None,
            request_bytes,
            round_trip_ms: elapsed.as_millis() as u64,
        }
    }

    fn at_info(&self) -> bool {
        // Keep short syncs, incremental screens and small training shards at debug.
        let threshold = match self.kind {
            ComputeKind::CurateScreen
            | ComputeKind::RunGruTrain
            | ComputeKind::RunCombine
            | ComputeKind::RunBacktest
            | ComputeKind::RunCryptoGru
            | ComputeKind::RunCryptoCombine
            | ComputeKind::RunCryptoBacktest => 1_000,
            _ => 5_000,
        };
        self.round_trip_ms >= threshold
    }

    pub(super) fn log(
        &self,
        task: Option<&TaskMetrics>,
        outcome: Outcome,
        reply: Option<ChunkExecStats>,
    ) {
        macro_rules! emit {
            ($level:expr) => {
                tracing::event!(
                    $level,
                    task_id = task.map(|t| t.id),
                    run_epoch = task.map(|t| t.epoch),
                    worker = self.worker,
                    session_id = self.session,
                    req_id = self.req_id,
                    kind = ?self.kind,
                    range = ?self.range,
                    tile = ?self.tile,
                    request_bytes = self.request_bytes,
                    requested_mb = self.requested_mb,
                    round_trip_ms = self.round_trip_ms,
                    worker_elapsed_ms = reply.map(|s| s.worker_elapsed_ms),
                    peak_reserved_bytes = reply.map(|s| s.peak_reserved_bytes),
                    memory_wait_ms = reply.map(|s| s.memory_wait_ms),
                    queue_wait_ms = reply.map(|s| s.queue_wait_ms),
                    data_fetch_ms = reply.map(|s| s.data_fetch_ms),
                    compute_core_secs = reply.map(|s| s.compute_core_secs),
                    is_cpu_time_exact = reply.map(|s| s.is_cpu_time_exact),
                    completed_units = reply.map(|s| s.completed_units),
                    outcome = ?outcome,
                    "compute attempt completed"
                )
            };
        }
        if self.at_info() {
            emit!(tracing::Level::INFO);
        } else {
            emit!(tracing::Level::DEBUG);
        }
    }
}

impl BatchAccounting {
    pub(super) fn finalize_reply(
        &mut self,
        request: RequestMetrics<'_>,
        reply: Result<Result<Reply, RecvError>, tokio::time::error::Elapsed>,
        pinned: bool,
    ) -> Result<(), ProtoError> {
        match reply {
            Ok(Ok((result, stats))) => {
                let outcome = result
                    .as_ref()
                    .map_or_else(|e| Outcome::Worker(e.kind), |_| Outcome::Success);
                self.add(request, outcome, Some(stats));
                result.map(|_| ()).map_err(wire_error)
            }
            Ok(Err(_)) => {
                let worker = request.worker;
                self.add(request, Outcome::Disconnected, None);
                if pinned {
                    return Err(ProtoError::Storage(format!(
                        "pinned worker {worker} unavailable"
                    )));
                }
                Ok(())
            }
            Err(_) => {
                self.add(request, Outcome::Timeout, None);
                Err(ProtoError::Storage("finalize timed out".into()))
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Stage {
    attempts: u64,
    failures: u64,
    resource_rejections: u64,
    request_bytes: u64,
    peak_reserved_bytes: u64,
    round_trip_ms: u64,
    worker_elapsed_ms: u64,
    queue_wait_ms: u64,
    data_fetch_ms: u64,
    memory_wait_ms: u64,
    pub(super) compute_core_secs: f64,
    pub(super) estimated_core_secs: f64,
}

pub(in crate::cluster) struct TaskMetrics {
    id: i64,
    epoch: i64,
    stages: HashMap<ComputeKind, Stage>,
    last_flush: Instant,
}

impl TaskMetrics {
    pub(super) fn new((id, epoch): (i64, i64)) -> Self {
        Self {
            id,
            epoch,
            stages: HashMap::new(),
            last_flush: Instant::now(),
        }
    }

    pub(super) fn add(
        &mut self,
        request: RequestMetrics<'_>,
        outcome: Outcome,
        stats: ChunkExecStats,
    ) -> &mut Stage {
        let stage = self.stages.entry(request.kind).or_default();
        stage.attempts += 1;
        if outcome.resource_rejected() {
            stage.resource_rejections += 1;
        } else if outcome != Outcome::Success {
            stage.failures += 1;
        }
        stage.request_bytes = stage.request_bytes.saturating_add(request.request_bytes);
        stage.peak_reserved_bytes = stage.peak_reserved_bytes.max(stats.peak_reserved_bytes);
        stage.round_trip_ms = stage.round_trip_ms.saturating_add(request.round_trip_ms);
        stage.worker_elapsed_ms = stage
            .worker_elapsed_ms
            .saturating_add(stats.worker_elapsed_ms);
        stage.queue_wait_ms = stage.queue_wait_ms.saturating_add(stats.queue_wait_ms);
        stage.data_fetch_ms = stage.data_fetch_ms.saturating_add(stats.data_fetch_ms);
        stage.memory_wait_ms = stage.memory_wait_ms.saturating_add(stats.memory_wait_ms);
        stage
    }

    pub(in crate::cluster) fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }

    pub(super) fn due(&self) -> bool {
        !self.is_empty() && self.last_flush.elapsed() >= Duration::from_secs(1)
    }

    pub(super) fn clear(&mut self) {
        self.stages.clear();
        self.last_flush = Instant::now();
    }

    pub(in crate::cluster) fn persist_in(
        &self,
        tx: &Transaction<'_>,
        core_secs: f64,
        now: &str,
    ) -> qsuite_storage::Result<()> {
        // Same IMMEDIATE transaction as cost sampling and core accounting.
        // In particular, pausing/cancelling can leave last_run_epoch unchanged.
        if !tx
            .prepare_cached(
                "SELECT 1 FROM tasks WHERE task_id=? AND run_epoch=? AND status='running'",
            )?
            .exists(params![self.id, self.epoch])?
        {
            return Ok(());
        }
        if core_secs > 0. {
            TaskStore::add_task_core_secs_in(tx, self.id, self.epoch, core_secs, now)?;
        } else {
            tx.prepare_cached(
                "INSERT OR IGNORE INTO task_stats(task_id,last_run_epoch,updated_at) VALUES(?,?,?)",
            )?
            .execute(params![self.id, self.epoch, now])?;
        }

        let mut update = tx.prepare_cached(
            "UPDATE task_stats SET last_run_epoch=?2, updated_at=?3,
             stage_durations_json=json_set(stage_durations_json,
                ?4||'.round_trip_ms', coalesce(json_extract(stage_durations_json,?4||'.round_trip_ms'),0)+?5,
                ?4||'.worker_elapsed_ms', coalesce(json_extract(stage_durations_json,?4||'.worker_elapsed_ms'),0)+?6,
                ?4||'.queue_wait_ms', coalesce(json_extract(stage_durations_json,?4||'.queue_wait_ms'),0)+?7,
                ?4||'.data_fetch_ms', coalesce(json_extract(stage_durations_json,?4||'.data_fetch_ms'),0)+?8,
                ?4||'.memory_wait_ms', coalesce(json_extract(stage_durations_json,?4||'.memory_wait_ms'),0)+?9),
             biz_counters_json=json_set(biz_counters_json,
                ?4||'.attempts', coalesce(json_extract(biz_counters_json,?4||'.attempts'),0)+?10,
                ?4||'.failures', coalesce(json_extract(biz_counters_json,?4||'.failures'),0)+?11,
                ?4||'.resource_rejections', coalesce(json_extract(biz_counters_json,?4||'.resource_rejections'),0)+?12,
                ?4||'.request_bytes', coalesce(json_extract(biz_counters_json,?4||'.request_bytes'),0)+?13,
                ?4||'.compute_core_secs', coalesce(json_extract(biz_counters_json,?4||'.compute_core_secs'),0)+?14,
                ?4||'.estimated_core_secs', coalesce(json_extract(biz_counters_json,?4||'.estimated_core_secs'),0)+?15,
                ?4||'.peak_reserved_bytes', max(coalesce(json_extract(biz_counters_json,?4||'.peak_reserved_bytes'),0),?16))
             WHERE task_id=?1 AND last_run_epoch<=?2 AND is_finalized=0"
        )?;
        for (kind, d) in &self.stages {
            update.execute(params![
                self.id,
                self.epoch,
                now,
                format!("$.compute.{kind:?}"),
                d.round_trip_ms,
                d.worker_elapsed_ms,
                d.queue_wait_ms,
                d.data_fetch_ms,
                d.memory_wait_ms,
                d.attempts,
                d.failures,
                d.resource_rejections,
                d.request_bytes,
                d.compute_core_secs,
                d.estimated_core_secs,
                d.peak_reserved_bytes,
            ])?;
        }
        Ok(())
    }
}
