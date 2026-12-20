use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_store::{CreateStudyFactorSetInput, FactorSetStatus, StudyFactorSetDetail};
use qsuite_research::FactorResearchExt;
use qsuite_storage::tasks::TaskStatus;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

impl TaskManager {
    pub async fn create_study_factor_set(
        &self,
        target: String,
        input: CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.blocking(move |m| {
            let result = m
                .factor_store()
                .create_study_factor_set(Some(&target), &input)?;
            if result.set.build_task_id.is_some() {
                m.wake_tasks();
            }
            Ok(result)
        })
        .await
    }

    async fn stop_set_build(
        &self,
        target: String,
        set_id: i64,
        require_active: bool,
        wait_for_terminal: bool,
    ) -> Result<String> {
        let (target, task) = self
            .blocking(move |m| {
                let set = m
                    .factor_store()
                    .get_study_factor_set(Some(&target), set_id)?
                    .set;
                let target = set.study_id.to_string();
                if matches!(
                    set.status,
                    FactorSetStatus::Queued | FactorSetStatus::Running
                ) && let Some(id) = set.build_task_id
                {
                    m.cancel_current(id)?;
                    Ok((target, Some(id)))
                } else if require_active {
                    Err(JobsError::Conflict("factor set has no active build".into()))
                } else {
                    Ok((target, None))
                }
            })
            .await?;
        if wait_for_terminal && let Some(id) = task {
            self.wait_control(id).await?;
        }
        Ok(target)
    }

    pub async fn cancel_study_factor_set(
        &self,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let target = self.stop_set_build(target, set_id, true, false).await?;
        self.blocking(move |m| {
            Ok(m.factor_store()
                .get_study_factor_set(Some(&target), set_id)?)
        })
        .await
    }

    pub async fn delete_study_factor_set(&self, target: String, set_id: i64) -> Result<bool> {
        let target = self.stop_set_build(target, set_id, false, true).await?;
        self.blocking(move |m| {
            Ok(m.factor_store()
                .delete_study_factor_set(Some(&target), set_id)?)
        })
        .await
    }

    pub async fn retry_study_factor_set(
        &self,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        self.blocking(move |m| {
            let store = m.factor_store();
            let set = store.get_study_factor_set(Some(&target), set_id)?.set;
            let id = set
                .build_task_id
                .ok_or_else(|| JobsError::Conflict("factor set has no build task".into()))?;
            let task = m.task(id)?;
            match task.status {
                TaskStatus::Running if task.wait_reason.as_deref() == Some("backoff") => {
                    m.inner
                        .retry_signal
                        .send_modify(|p| *p = (id, p.1.wrapping_add(1)));
                }
                TaskStatus::Failed | TaskStatus::Cancelled => {
                    m.retry(
                        id,
                        &format!("factor-set-{}", Utc::now().timestamp_nanos_opt().unwrap()),
                    )?;
                    m.wake_tasks();
                }
                _ => {
                    return Err(JobsError::Conflict(
                        "factor set build cannot be retried".into(),
                    ));
                }
            }
            Ok(store.get_study_factor_set(Some(&set.study_id.to_string()), set_id)?)
        })
        .await
    }

    pub(super) async fn factor_set_attempt(
        &self,
        id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
        failures: usize,
    ) -> Result<Option<Duration>> {
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            let ctx = ctx.clone();
            move |m| {
                let mut current = String::new();
                m.with_backend(WorkloadId::FactorSetBuild(id), rx, drain, None, |backend| {
                    Ok(m.factor_store()
                        .execute_study_factor_set_build_with_backend(
                            id,
                            backend,
                            Some(&stop),
                            &mut |stage, done, total| {
                                if stage == "正交去重" {
                                    if current != stage {
                                        tracing::info!(task_id=id,source_task_id=?ctx.task.source_task_id,processed=done,total,"starting factor set screen");
                                        current = stage.to_string();
                                    }
                                    return Ok(());
                                }
                                if stage != current {
                                    ctx.update_stage(stage, "因子")
                                        .map_err(jobs_err_to_factor_store_err)?;
                                    current = stage.to_string();
                                }
                                ctx.report_progress(done as i64, Some(total as i64))
                                    .map_err(jobs_err_to_factor_store_err)
                            },
                        )
                        .map(|_| ()))
                })
            }
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result=&mut work=>result,
            _=control_requested(&mut control)=>{
                stop.store(true,Ordering::Release);
                cancel.send_replace(true);
                work.await
            }
            _=shutdown_requested(shutdown)=>{
                drain.store(true,Ordering::Release);
                stop.store(true,Ordering::Release);
                self.inner.cluster.changed();
                work.await
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(None);
        }
        match result? {
            Ok(()) => Ok(None),
            Err(FactorStoreError::Storage(error))
                if failures < RETRY_SECONDS.len()
                    && self.task(id)?.status == TaskStatus::Running =>
            {
                tracing::warn!(task_id = id, attempt = failures + 1, %error, "retrying factor set build");
                Ok(Some(Duration::from_secs(RETRY_SECONDS[failures])))
            }
            Err(err) => Err(err.into()),
        }
    }
}
