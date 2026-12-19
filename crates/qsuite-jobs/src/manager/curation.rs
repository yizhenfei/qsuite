use super::{Arc, JobManager, JobsError, Result, watch};
use crate::cluster::{ClusterComputeBackend, WorkloadId};
use qsuite_factor_store::{
    CurateOptions, CurationRunMode, CurationRunRecord, StudySeedOptions, StudySeedReport,
};
use qsuite_research::FactorResearchExt;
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
        let guard = self
            .inner
            .direct_runner
            .clone()
            .try_lock_owned()
            .map_err(|_| JobsError::Conflict("curation is already running".into()))?;
        let (run, task) = self
            .blocking(move |manager| {
                let run = manager.store().start_direct_curation(mode)?;
                manager.inner.autoscaler.wake.notify_one();
                let id = run.id;
                let task = tokio::spawn(async move {
                    let _guard = guard;
                    let standalone = if manager
                        .inner
                        .daemon
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        None
                    } else {
                        Some(manager.inner.scheduler.lock().await)
                    };
                    let mut listeners =
                        if standalone.is_some() && !manager.inner.cluster.is_serving() {
                            Some(manager.inner.cluster.serve().await?)
                        } else {
                            None
                        };
                    let result = manager
                        .blocking(move |m| {
                            let drain = m.inner.direct_drain.clone();
                            let opts = CurateOptions {
                                mode,
                                existing_run_id: Some(id),
                                drain: Some(drain.clone()),
                                ..Default::default()
                            };
                            let (_cancel, rx) = watch::channel(false);
                            m.with_backend(
                                WorkloadId::CurationRun(id),
                                rx,
                                drain,
                                None,
                                |backend| {
                                    Ok(m.factor_store()
                                        .curate_factors_with_backend(backend, &opts, None)?)
                                },
                            )
                        })
                        .await;
                    if let Some(listeners) = listeners.as_mut() {
                        manager.inner.cluster.shutdown().await;
                        listeners.shutdown().await;
                    }
                    if let Err(err) = &result {
                        let message = err.to_string();
                        manager
                            .blocking(move |m| {
                                Ok(m.factor_store().fail_curation_run(id, &message)?)
                            })
                            .await?;
                    }
                    result
                });
                Ok((run, task))
            })
            .await?;
        if wait {
            task.await.map_err(std::io::Error::other)?
        } else {
            Ok(run)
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
