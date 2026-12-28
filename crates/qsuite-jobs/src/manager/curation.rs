use super::{Arc, JobManager, JobsError, Result, shutdown_requested, shutting_down, watch};
use crate::cluster::{ClusterComputeBackend, WorkloadId};
use crate::{BackgroundTaskStatus, CurationParams, CurationTask};
use qsuite_factor_service::{CurationRunMode, StudySeedOptions, StudySeedReport};
use qsuite_worker_proto::KernelBackend;
use std::sync::atomic::AtomicBool;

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
            ClusterComputeBackend::new(self.inner.cluster.clone(), workload, cancel, drain)
                .with_observation_claim(self.observation_claim);
        if let WorkloadId::SeedRun(id) | WorkloadId::FactorSetBuild(id) = workload {
            let (_, epoch) = self
                .observation_claim
                .filter(|(task, _)| *task == id)
                .ok_or_else(|| JobsError::Conflict(format!("missing study task claim #{id}")))?;
            backend =
                backend.with_study_dispatch(self.factor_service().study_dispatch_guard(id, epoch)?);
        }
        if let Some(callback) = on_waiting {
            backend = backend.with_on_waiting(callback);
        }
        run(&mut backend)
    }

    pub async fn trigger_curation(
        &self,
        mode: CurationRunMode,
        wait: bool,
    ) -> Result<CurationTask> {
        self.trigger_curation_with_batch_size(mode, None, wait)
            .await
    }

    pub async fn trigger_curation_with_batch_size(
        &self,
        mode: CurationRunMode,
        batch_size: Option<usize>,
        wait: bool,
    ) -> Result<CurationTask> {
        self.trigger_curation_for_actor(&super::TaskActor::Admin, mode, batch_size, wait)
            .await
    }

    pub async fn trigger_curation_for_actor(
        &self,
        actor: &super::TaskActor,
        mode: CurationRunMode,
        batch_size: Option<usize>,
        wait: bool,
    ) -> Result<CurationTask> {
        self.trigger_curation_with_options(
            actor,
            qsuite_core::MarketDomain::CnA,
            mode,
            None,
            batch_size,
            wait,
        )
        .await
    }

    pub async fn trigger_curation_with_options(
        &self,
        actor: &super::TaskActor,
        market: qsuite_core::MarketDomain,
        mode: CurationRunMode,
        anchor_config: Option<qsuite_factor_types::CurationAnchorConfig>,
        batch_size: Option<usize>,
        wait: bool,
    ) -> Result<CurationTask> {
        if batch_size == Some(0) {
            return Err(JobsError::Invalid("batch_size must be positive".into()));
        }
        if let Some(cfg) = anchor_config {
            cfg.validate().map_err(JobsError::Invalid)?;
        }
        let submitter = actor.submitted_by().map(str::to_owned);
        let (task, standalone) = self
            .blocking(move |m| {
                let params = CurationParams {
                    market,
                    mode,
                    anchor_config,
                    batch_size,
                };
                let stats = m.factor_service().curation_stats_for_market(Some(market))?;
                let total = match params.mode {
                    CurationRunMode::FullRebuild => stats.total_expr_factors,
                    CurationRunMode::Incremental => stats.pending_factors,
                };
                let task =
                    m.store()
                        .queue_curation_with_submitter(params, total, submitter.as_deref())?;
                let standalone = m.wake_tasks();
                m.inner.autoscaler.wake.notify_one();
                Ok((task, standalone))
            })
            .await?;
        if !wait {
            return CurationTask::from_task(task, None);
        }
        let task_id = task.id;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        let mut updates = self.inner.bt_changes.subscribe();
        let final_task = loop {
            let current = self
                .blocking(move |m| m.store().curation_task(task_id))
                .await?;
            if matches!(
                current.status,
                BackgroundTaskStatus::Paused
                    | BackgroundTaskStatus::Completed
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
        Ok(final_task)
    }

    pub fn get_curation_task(&self, id: i64) -> Result<CurationTask> {
        self.store().curation_task(id)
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
