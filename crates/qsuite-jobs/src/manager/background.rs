use super::{JobManager, JobsError, Result, shutting_down};
use crate::cluster::WorkloadId;
use crate::{
    BackgroundTask, BackgroundTaskFilter, BackgroundTaskKind, BackgroundTaskPage,
    BackgroundTaskStatus, Checkpoint, CurationParams, CurationSummary, SubmitBackgroundTaskInput,
    WaveBase,
};
use qsuite_factor_store::{CurateOptions, CurationProgress, CurationRunMode, CurationRunStatus};
use qsuite_research::FactorResearchExt;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::watch;

struct Wave {
    task: BackgroundTask,
    run_id: i64,
    batch_size: Option<usize>,
    stop: Arc<AtomicBool>,
    start: Instant,
    base_ms: u64,
    base_done: usize,
    summary: CurationSummary,
}

impl Wave {
    fn advance(&mut self, progress: CurationProgress) -> Result<()> {
        self.task.progress_done += progress.batch_scanned;
        self.task.progress_total = self.base_done + progress.total_remaining_at_start;
        self.task.stage = progress.stage;
        self.task.active_ms = self.base_ms + self.start.elapsed().as_millis() as u64;
        self.summary.kept_count += progress.batch_kept;
        self.summary.dup_count += progress.batch_dup;
        self.summary.low_quality_count += progress.batch_low_quality;
        for (key, count) in progress.detail_delta {
            *self.summary.detail.entry(key).or_default() += count;
        }
        self.summary.stock_anchor_range = Some(progress.stock_anchor_range);
        if progress.etf_anchor_range.is_some() {
            self.summary.etf_anchor_range = progress.etf_anchor_range;
        }
        self.task.summary = serde_json::to_value(&self.summary)?;
        Ok(())
    }

    fn run(
        mut self,
        manager: JobManager,
        cancel: watch::Receiver<bool>,
        drain: Arc<AtomicBool>,
    ) -> Result<()> {
        let id = self.task.id;
        let waiting = {
            let m = manager.clone();
            let saved_stage = Arc::new(Mutex::new(None::<String>));
            Box::new(move |is_waiting: bool| {
                if let Err(error) = m.set_background_waiting(id, is_waiting, &saved_stage) {
                    tracing::error!(%error, "could not update background task stage");
                }
            })
        };
        let on_stage = {
            let m = manager.clone();
            Arc::new(move |stage: &str| {
                if let Err(error) = m.set_background_stage(id, stage) {
                    tracing::error!(%error, stage, "could not update background task stage");
                }
            })
        };
        let opts = CurateOptions {
            existing_run_id: Some(self.run_id),
            reset_before_run: Some(false),
            batch_size: self.batch_size,
            stop: Some(self.stop.clone()),
            drain: Some(drain.clone()),
            on_stage: Some(on_stage),
            ..Default::default()
        };
        let mut failure = None;
        let result = manager.with_backend(
            WorkloadId::BackgroundTask(id),
            cancel,
            drain,
            Some(waiting),
            |backend| {
                Ok(manager.factor_store().curate_factors_with_backend(
                    backend,
                    &opts,
                    Some(&mut |progress| {
                        if let Err(error) = self.advance(progress).and_then(|()| {
                            manager
                                .store()
                                .save_background_task(self.task.clone(), None)
                        }) {
                            failure = Some(error);
                            self.stop.store(true, Ordering::Release);
                        }
                    }),
                )?)
            },
        );
        if let Some(err) = failure {
            return Err(err);
        }
        result?;
        Ok(())
    }
}

impl JobManager {
    fn set_background_stage(&self, id: i64, stage: &str) -> Result<()> {
        let mut task = self.store().get_background_task(id)?;
        if task.status == BackgroundTaskStatus::Running && task.stage != stage {
            task.stage = stage.into();
            self.store().save_background_task(task, None)?;
        }
        Ok(())
    }

    fn set_background_waiting(
        &self,
        id: i64,
        is_waiting: bool,
        saved_stage: &Mutex<Option<String>>,
    ) -> Result<()> {
        let mut task = self.store().get_background_task(id)?;
        if task.status != BackgroundTaskStatus::Running {
            return Ok(());
        }
        if is_waiting {
            if task.stage != "等待算力节点接入" {
                let prev = if matches!(
                    task.stage.as_str(),
                    "" | "排队等待执行" | "服务重启待自动续跑"
                ) {
                    "准备治理环境".to_string()
                } else {
                    task.stage.clone()
                };
                *saved_stage.lock().unwrap() = Some(prev);
                task.stage = "等待算力节点接入".into();
                self.store().save_background_task(task, None)?;
            }
        } else if task.stage == "等待算力节点接入" {
            task.stage = saved_stage
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| "准备治理环境".into());
            self.store().save_background_task(task, None)?;
        }
        Ok(())
    }

    pub async fn list_background_tasks(
        &self,
        filter: Option<BackgroundTaskFilter>,
        kind: Option<BackgroundTaskKind>,
        limit: u32,
        offset: u64,
    ) -> Result<BackgroundTaskPage> {
        self.blocking(move |m| m.store().list_background_tasks(filter, kind, limit, offset))
            .await
    }

    pub async fn get_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.blocking(move |m| m.store().get_background_task(id))
            .await
    }

    pub async fn submit_background_task(
        &self,
        input: SubmitBackgroundTaskInput,
    ) -> Result<BackgroundTask> {
        self.blocking(move |m| {
            let task = match input.kind {
                BackgroundTaskKind::FactorCuration => {
                    let params = CurationParams::parse(input.params)?;
                    let stats = m.factor_store().curation_stats()?;
                    let total = match params.mode {
                        CurationRunMode::FullRebuild => stats.total_expr_factors,
                        CurationRunMode::Incremental => stats.pending_factors,
                    };
                    m.store().queue_curation(params, total)?
                }
            };
            m.wake_tasks();
            m.inner.autoscaler.wake.notify_one();
            Ok(task)
        })
        .await
    }

    pub async fn resume_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.blocking(move |m| {
            m.store().get_background_task(id)?;
            let version = m.task(id)?.state_version;
            let (_, task) = m.resume_with_snapshot(id, version, |tx, _| {
                crate::store::Store::get_background_task_in(tx, id)
            })?;
            Ok(task)
        })
        .await
    }
    pub async fn pause_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.blocking(move |m| {
            m.store().get_background_task(id)?;
            m.pause_current(id)?;
            m.store().get_background_task(id)
        })
        .await
    }
    pub async fn cancel_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.blocking(move |m| {
            m.store().get_background_task(id)?;
            m.cancel_current(id)?;
            m.store().get_background_task(id)
        })
        .await
    }
    fn reconcile_wave(
        &self,
        task: &mut BackgroundTask,
        base: WaveBase,
    ) -> Result<CurationRunStatus> {
        let run = self.factor_store().get_curation_run(base.run_id)?;
        let mut summary = base.summary;
        summary.kept_count += run.kept_count;
        summary.dup_count += run.dup_count;
        summary.low_quality_count += run.low_quality_count;
        for (key, count) in run.detail {
            *summary.detail.entry(key).or_default() += count;
        }
        if !run.stock_anchor_range.is_empty() {
            summary.stock_anchor_range = Some(run.stock_anchor_range);
        }
        if run.etf_anchor_range.is_some() {
            summary.etf_anchor_range = run.etf_anchor_range;
        }
        task.progress_done = base.done + run.scanned_count;
        task.active_ms = task.active_ms.max(base.active_ms + run.elapsed_ms);
        task.summary = serde_json::to_value(summary)?;
        Ok(run.status)
    }

    fn prepare_wave(
        &self,
        mut task: BackgroundTask,
        checkpoint: Checkpoint,
        stop: Arc<AtomicBool>,
    ) -> Result<Wave> {
        let params = CurationParams::parse(task.params.clone())?;
        if let Some(base) = checkpoint.wave {
            self.reconcile_wave(&mut task, base)?;
        }
        if stop.load(Ordering::Acquire)
            || *self.control.as_ref().unwrap().borrow() != super::ControlSignal::Run
        {
            return Err(JobsError::Conflict("paused".into()));
        }
        if params.mode == CurationRunMode::FullRebuild && !checkpoint.initialized {
            self.store().reset_background_curation(task.id)?;
        }
        task.progress_total =
            task.progress_done + self.factor_store().curation_stats()?.pending_factors;
        task.stage = "准备治理环境".into();
        let summary = serde_json::from_value(task.summary.clone())?;
        let run_id = self.store().start_background_wave(task.clone())?;
        self.inner.autoscaler.wake.notify_one();
        Ok(Wave {
            run_id,
            stop,
            batch_size: params.batch_size,
            start: Instant::now(),
            base_ms: task.active_ms,
            base_done: task.progress_done,
            summary,
            task,
        })
    }

    pub(super) async fn run_background(
        &self,
        id: i64,
        cp: Option<qsuite_storage::tasks::TaskCheckpoint>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let task = self.store().get_background_task(id)?;
        let checkpoint = match cp {
            Some(value) => serde_json::from_str(&value.cursor_json)?,
            None => self.store().background_checkpoint(id)?,
        };
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let drain = Arc::new(AtomicBool::new(false));
        let (abort, cancel) = watch::channel(false);
        let mut control = self.control.clone().unwrap();
        let prepared = self
            .blocking(move |m| m.prepare_wave(task, checkpoint, stop))
            .await;
        let mut timing = None;
        let result = match prepared {
            Err(error) => Err(error),
            Ok(wave) => {
                timing = Some((wave.start, wave.base_ms));
                let draining = drain.clone();
                let work = self.blocking(move |m| wave.run(m, cancel, drain));
                tokio::pin!(work);
                tokio::select! {
                    r=&mut work=>r,
                    _=super::control_requested(&mut control)=>{
                        flag.store(true,Ordering::Release);abort.send_replace(true);work.await
                    }
                    _=super::shutdown_requested(shutdown)=>{
                        draining.store(true,Ordering::Release);self.inner.cluster.changed();work.await
                    }
                }
            }
        };
        let drain = shutting_down(shutdown);
        self.blocking(move |m| m.finish_background(id, timing, result, drain))
            .await
    }

    fn finish_background(
        &self,
        id: i64,
        timing: Option<(Instant, u64)>,
        result: Result<()>,
        drain: bool,
    ) -> Result<()> {
        use BackgroundTaskStatus::*;
        let signal = *self.control.as_ref().unwrap().borrow();
        let mut task = self.store().get_background_task(id)?;
        let mut error = result.as_ref().err().map(ToString::to_string);
        let mut checkpoint = self.store().background_checkpoint(id)?;
        if let Some((start, base_ms)) = timing {
            task.active_ms = base_ms + start.elapsed().as_millis() as u64;
            if let Some(base) = checkpoint.wave.take() {
                let run_id = base.run_id;
                let status = self.reconcile_wave(&mut task, base)?;
                if status == CurationRunStatus::Running {
                    let message = match signal {
                        super::ControlSignal::Cancel => "cancelled by user".to_string(),
                        super::ControlSignal::Pause => "paused by user".to_string(),
                        super::ControlSignal::Run => error
                            .get_or_insert_with(|| {
                                "qworker exited before completing curation".into()
                            })
                            .clone(),
                    };
                    self.db_pool().write_tx_finalizing(|tx| {
                        qsuite_factor_store::FactorStore::fail_curation_run_in(
                            tx, run_id, &message,
                        )?;
                        Ok::<_, JobsError>(())
                    })?;
                } else if status == CurationRunStatus::Failed
                    && error.is_none()
                    && signal == super::ControlSignal::Run
                {
                    error = Some("curation interrupted".into());
                }
            }
        }
        let (status, stage) = match signal {
            super::ControlSignal::Pause => (Paused, "已暂停"),
            super::ControlSignal::Cancel => {
                task.status = Cancelled;
                task.stage = "已取消".into();
                task.error_message = None;
                self.store()
                    .finalize_background_task(task, Some(checkpoint))?;
                return Ok(());
            }
            _ if drain => (Queued, "服务重启待自动续跑"),
            _ if error.is_some() => {
                task.error_message = error;
                (Failed, "执行失败")
            }
            _ => {
                task.progress_done = task.progress_total;
                (Completed, "已完成")
            }
        };
        task.status = status;
        task.stage = stage.into();
        self.store()
            .finalize_background_task(task, Some(checkpoint))?;
        Ok(())
    }
}
