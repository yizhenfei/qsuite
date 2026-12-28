use super::{JobManager, JobsError, Result, shutting_down};
use crate::cluster::WorkloadId;
use crate::{
    BackgroundTask, BackgroundTaskStatus, Checkpoint, CurationParams, CurationSummary, WaveBase,
};
use qsuite_factor_service::{CurateOptions, CurationProgress, CurationRunMode, CurationRunStatus};
use qsuite_research::FactorResearchExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::watch;

struct Wave {
    task: BackgroundTask,
    run_id: i64,
    market: qsuite_core::MarketDomain,
    anchor_config: qsuite_factor_types::CurationAnchorConfig,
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
        if progress.anchor_config.stock.is_some() {
            self.summary.anchor_config.stock = progress.anchor_config.stock;
        }
        if progress.anchor_config.etf.is_some() {
            self.summary.anchor_config.etf = progress.anchor_config.etf;
        }
        if progress.anchor_config.crypto.is_some() {
            self.summary.anchor_config.crypto = progress.anchor_config.crypto;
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
        let on_stage = {
            let m = manager.clone();
            Arc::new(move |stage: &str| {
                if let Err(error) = m.set_background_stage(id, stage) {
                    tracing::error!(%error, stage, "could not update background task stage");
                }
            })
        };
        let opts = CurateOptions {
            market: self.market,
            anchor_config: self.anchor_config,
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
            None,
            |backend| {
                Ok(manager.factor_service().curate_factors_with_backend(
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

    fn reconcile_wave(
        &self,
        task: &mut BackgroundTask,
        base: WaveBase,
    ) -> Result<CurationRunStatus> {
        let run = self.factor_service().get_curation_run(base.run_id)?;
        let mut summary = base.summary;
        summary.kept_count += run.kept_count;
        summary.dup_count += run.dup_count;
        summary.low_quality_count += run.low_quality_count;
        for (key, count) in run.detail {
            *summary.detail.entry(key).or_default() += count;
        }
        if run.anchor_config.stock.is_some() {
            summary.anchor_config.stock = run.anchor_config.stock;
        }
        if run.anchor_config.etf.is_some() {
            summary.anchor_config.etf = run.anchor_config.etf;
        }
        if run.anchor_config.crypto.is_some() {
            summary.anchor_config.crypto = run.anchor_config.crypto;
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
            self.store()
                .reset_background_curation(task.id, params.market)?;
        }
        task.progress_total = task.progress_done
            + self
                .factor_service()
                .curation_stats_for_market(Some(params.market))?
                .pending_factors;
        task.stage = "准备治理环境".into();
        let summary = serde_json::from_value(task.summary.clone())?;
        let anchor_config = params
            .anchor_config
            .unwrap_or_else(|| self.site_settings().curation_anchors);
        let run_id = self
            .store()
            .start_background_wave(task.clone(), params.market)?;
        self.inner.autoscaler.wake.notify_one();
        Ok(Wave {
            run_id,
            market: params.market,
            anchor_config,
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
        let (task, checkpoint) = self
            .blocking(move |m| {
                let task = m.store().get_background_task(id)?;
                let checkpoint = match cp {
                    Some(value) => serde_json::from_str(&value.cursor_json)?,
                    None => m.store().background_checkpoint(id)?,
                };
                Ok((task, checkpoint))
            })
            .await?;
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
                        qsuite_factor_service::FactorService::fail_curation_run_in(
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
        // The store saves wave metadata. The executor's result drives the
        // epoch-checked lifecycle transition in TaskManager::finish.
        let (status, stage, outcome) = match (signal, error) {
            (super::ControlSignal::Pause, _) => (Paused, "已暂停", Ok(())),
            (super::ControlSignal::Cancel, _) => {
                task.error_message = None;
                (Cancelled, "已取消", Ok(()))
            }
            _ if drain => (Queued, "服务重启待自动续跑", Ok(())),
            (_, Some(message)) => {
                task.error_message = Some(message.clone());
                (Failed, "执行失败", Err(JobsError::External(message)))
            }
            _ => {
                task.progress_done = task.progress_total;
                (Completed, "已完成", Ok(()))
            }
        };
        task.status = status;
        task.stage = stage.into();
        self.store()
            .finalize_background_task(task, Some(checkpoint))?;
        outcome
    }
}
