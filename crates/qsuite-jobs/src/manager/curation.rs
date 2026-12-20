use super::{Arc, JobManager, JobsError, Result, shutdown_requested, shutting_down, watch};
use crate::cluster::{ClusterComputeBackend, WorkloadId};
use crate::{BackgroundTask, BackgroundTaskStatus, CurationParams, CurationSummary};
use qsuite_factor_store::{
    CurationRunMode, CurationRunRecord, CurationRunStatus, StudySeedOptions, StudySeedReport,
};
use qsuite_worker_proto::KernelBackend;
use std::sync::atomic::AtomicBool;

fn project_curation_run(task: &BackgroundTask, mode: CurationRunMode) -> CurationRunRecord {
    let summary: Option<CurationSummary> = serde_json::from_value(task.summary.clone()).ok();
    let status = match task.status {
        BackgroundTaskStatus::Completed => CurationRunStatus::Completed,
        BackgroundTaskStatus::Failed | BackgroundTaskStatus::Cancelled => CurationRunStatus::Failed,
        BackgroundTaskStatus::Queued
        | BackgroundTaskStatus::Running
        | BackgroundTaskStatus::Pausing
        | BackgroundTaskStatus::Paused
        | BackgroundTaskStatus::Cancelling => CurationRunStatus::Running,
    };
    CurationRunRecord {
        id: task.id,
        mode,
        status,
        curation_version: 0,
        stock_anchor_range: summary
            .as_ref()
            .and_then(|s| s.stock_anchor_range.clone())
            .unwrap_or_default(),
        etf_anchor_range: summary.as_ref().and_then(|s| s.etf_anchor_range.clone()),
        stock_fp_hash: String::new(),
        etf_fp_hash: None,
        scanned_from_id: 0,
        scanned_to_id: 0,
        scanned_count: task.progress_done,
        kept_count: summary.as_ref().map_or(0, |s| s.kept_count),
        low_quality_count: summary.as_ref().map_or(0, |s| s.low_quality_count),
        dup_count: summary.as_ref().map_or(0, |s| s.dup_count),
        detail: summary
            .as_ref()
            .map(|s| s.detail.clone())
            .unwrap_or_default(),
        elapsed_ms: task.active_ms,
        error_message: task.error_message.clone(),
        started_at: task
            .started_at
            .clone()
            .unwrap_or_else(|| task.created_at.clone()),
        finished_at: task.finished_at.clone(),
    }
}

impl JobManager {
    pub(super) fn with_backend<T>(
        &self,
        workload: WorkloadId,
        cancel: watch::Receiver<bool>,
        drain: Arc<AtomicBool>,
        on_waiting: Option<Box<dyn Fn(bool) + Send + Sync>>,
        run: impl FnOnce(&mut dyn KernelBackend) -> Result<T>,
    ) -> Result<T> {
        let mut backend =
            ClusterComputeBackend::new(self.inner.cluster.clone(), workload, cancel, drain);
        if let Some(callback) = on_waiting {
            backend = backend.with_on_waiting(callback);
        }
        run(&mut backend)
    }

    pub async fn trigger_curation(
        &self,
        mode: CurationRunMode,
        wait: bool,
    ) -> Result<CurationRunRecord> {
        let (task, standalone) = self
            .blocking(move |m| {
                let params = CurationParams {
                    mode,
                    batch_size: None,
                };
                let stats = m.factor_store().curation_stats()?;
                let total = match params.mode {
                    CurationRunMode::FullRebuild => stats.total_expr_factors,
                    CurationRunMode::Incremental => stats.pending_factors,
                };
                let task = m.store().queue_curation(params, total)?;
                let standalone = m.wake_tasks();
                m.inner.autoscaler.wake.notify_one();
                Ok((task, standalone))
            })
            .await?;
        if !wait {
            return Ok(project_curation_run(&task, mode));
        }
        let task_id = task.id;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        let mut updates = self.inner.bt_changes.subscribe();
        let final_task = loop {
            let current = self
                .blocking(move |m| m.store().get_background_task(task_id))
                .await?;
            if matches!(
                current.status,
                BackgroundTaskStatus::Completed
                    | BackgroundTaskStatus::Failed
                    | BackgroundTaskStatus::Cancelled
            ) {
                break current;
            }
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => break current,
                res = updates.changed() => {
                    if res.is_err() {
                        break current;
                    }
                }
            }
        };
        if !shutting_down(&shutdown)
            && let Some(handle) = standalone
        {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => {}
                _ = handle => {}
            }
        }
        if final_task.status == BackgroundTaskStatus::Failed {
            return Err(JobsError::External(
                final_task
                    .error_message
                    .unwrap_or_else(|| "curation failed".into()),
            ));
        }
        self.blocking(move |m| {
            let cp = m.store().background_checkpoint(task_id)?;
            if let Some(run_id) = cp.last_run_id
                && let Ok(mut run) = m.factor_store().get_curation_run(run_id)
            {
                run.mode = mode;
                return Ok(run);
            }
            Ok(project_curation_run(&final_task, mode))
        })
        .await
    }

    pub fn get_curation_run_or_task(&self, id: i64) -> Result<CurationRunRecord> {
        match self.factor_store().get_curation_run(id) {
            Ok(run) => Ok(run),
            Err(_) => {
                let task = self.store().get_background_task(id)?;
                let params = CurationParams::parse(task.params.clone())?;
                if let Some(run_id) = self.store().background_checkpoint(id)?.last_run_id
                    && let Ok(mut run) = self.factor_store().get_curation_run(run_id)
                {
                    run.mode = params.mode;
                    return Ok(run);
                }
                Ok(project_curation_run(&task, params.mode))
            }
        }
    }

    pub async fn seed_study(
        &self,
        target: String,
        options: StudySeedOptions,
    ) -> Result<StudySeedReport> {
        let run = self.start_study_seed(target, options, true).await?;
        run.report.ok_or_else(|| {
            JobsError::External(
                run.error_message
                    .unwrap_or_else(|| "study seed interrupted".into()),
            )
        })
    }
}
