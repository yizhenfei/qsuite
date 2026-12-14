use super::{Event, JobManager, JobsError, Result, WorkerSupervisor, shutting_down};
use crate::{
    BackgroundTask, BackgroundTaskFilter, BackgroundTaskKind, BackgroundTaskPage,
    BackgroundTaskStatus, Checkpoint, CurationParams, CurationSummary, SubmitBackgroundTaskInput,
    WaveBase,
};
use qsuite_data_engine::DataEngine;
use qsuite_factor_store::{CurateOptions, CurationProgress, CurationRunMode, CurationRunStatus};
use qsuite_research::FactorResearchExt;
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq)]
enum BgStopIntent {
    Pause,
    Cancel,
}

pub(super) struct ActiveBgHandle {
    task_id: i64,
    stop: Arc<AtomicBool>,
    worker_task_id: Option<u64>,
    intent: Option<BgStopIntent>,
    done: watch::Sender<bool>,
}

impl Drop for ActiveBgHandle {
    fn drop(&mut self) {
        self.done.send_replace(true);
    }
}

struct ActiveGuard(JobManager);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.inner.active_bg_task.lock().unwrap().take();
    }
}

struct Claim {
    task: BackgroundTask,
    checkpoint: Checkpoint,
    stop: Arc<AtomicBool>,
    _guard: ActiveGuard,
}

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

    fn run_local(mut self, manager: JobManager) -> Result<()> {
        let mut data = DataEngine::new(manager.inner.market_data.clone());
        let opts = CurateOptions {
            existing_run_id: Some(self.run_id),
            reset_before_run: Some(false),
            batch_size: self.batch_size,
            stop: Some(self.stop.clone()),
            ..Default::default()
        };
        let mut failure = None;
        let result = manager.factor_store().curate_factors_with_progress(
            &mut data,
            None,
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
        );
        if let Some(err) = failure {
            return Err(err);
        }
        result?;
        Ok(())
    }

    async fn run_worker(
        mut self,
        manager: &JobManager,
        supervisor: WorkerSupervisor,
    ) -> Result<bool> {
        let (wid, mut events) = supervisor.start(json!({
            "cmd":"run_curation", "mode":"incremental", "run_id":self.run_id,
            "reset_before_run":false, "batch_size":self.batch_size
        }));
        {
            let mut active = manager.inner.active_bg_task.lock().unwrap();
            let handle = active.as_mut().unwrap();
            handle.worker_task_id = Some(wid);
            if handle.intent.is_some() {
                supervisor.cancel(wid);
            }
        }
        let mut message = None;
        let mut failure = None;
        while let Some(event) = events.recv().await {
            match event {
                Event::Started(_) => {}
                Event::Log(line) => message = Some(line),
                Event::Progress(mut value)
                    if value["event"] == "curation_progress" && failure.is_none() =>
                {
                    let update = async {
                        self.advance(serde_json::from_value(value["progress"].take())?)?;
                        let snapshot = self.task.clone();
                        manager
                            .blocking(move |m| m.store().save_background_task(snapshot, None))
                            .await
                    }
                    .await;
                    if let Err(err) = update {
                        supervisor.cancel(wid);
                        failure = Some(err);
                    }
                }
                Event::Progress(_) => {}
                Event::Finished(exit) => {
                    if let Some(error) = failure {
                        return Err(error);
                    }
                    if exit.code == 0 && exit.stop_reason.as_deref() == Some("drain_requested") {
                        return Ok(true);
                    }
                    if exit.code != 0 || exit.interrupted {
                        return Err(JobsError::External(
                            message.or(exit.stop_reason).unwrap_or_else(|| {
                                format!("qworker failed with code {}", exit.code)
                            }),
                        ));
                    }
                    return Ok(false);
                }
            }
        }
        Err(JobsError::External(
            message.unwrap_or_else(|| "qworker disconnected".into()),
        ))
    }
}

impl JobManager {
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
            m.ensure_bg_runner();
            Ok(task)
        })
        .await
    }

    pub async fn resume_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.blocking(move |m| {
            let task = m
                .store()
                .transition_background_task(id, BackgroundTaskStatus::Queued)?;
            m.ensure_bg_runner();
            Ok(task)
        })
        .await
    }

    pub async fn pause_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.stop_background_task(id, BgStopIntent::Pause).await
    }

    pub async fn cancel_background_task(&self, id: i64) -> Result<BackgroundTask> {
        self.stop_background_task(id, BgStopIntent::Cancel).await
    }

    async fn stop_background_task(&self, id: i64, intent: BgStopIntent) -> Result<BackgroundTask> {
        let done = self
            .blocking(move |m| {
                let mut active = m.inner.active_bg_task.lock().unwrap();
                if let Some(handle) = active.as_mut().filter(|h| h.task_id == id) {
                    if handle.intent == Some(BgStopIntent::Cancel) && intent == BgStopIntent::Pause
                    {
                        return Err(JobsError::Conflict("cancellation in progress".into()));
                    }
                    handle.intent = Some(intent);
                    handle.stop.store(true, Ordering::Release);
                    if let Some(wid) = handle.worker_task_id
                        && let Some(sup) = m.inner.supervisor.lock().unwrap().as_ref()
                    {
                        sup.cancel(wid);
                    }
                    Ok(Some(handle.done.subscribe()))
                } else {
                    let next = match intent {
                        BgStopIntent::Pause => BackgroundTaskStatus::Paused,
                        BgStopIntent::Cancel => BackgroundTaskStatus::Cancelled,
                    };
                    m.store().transition_background_task(id, next)?;
                    Ok(None)
                }
            })
            .await?;
        if let Some(mut rx) = done {
            let _ = rx.wait_for(|&done| done).await;
        }
        self.get_background_task(id).await
    }

    pub(super) fn recover_background_tasks(&self) -> Result<()> {
        self.factor_store().recover_stale_curation_runs()?;
        self.store().recover_running_background_tasks()?;
        Ok(())
    }

    pub(super) fn ensure_bg_runner(&self) {
        let manager = self.clone();
        let shutdown = self.inner.bg_shutdown.lock().unwrap().clone();
        tokio::spawn(async move {
            let _runner = manager.inner.bg_runner_lock.lock().await;
            while !shutdown.as_ref().is_some_and(shutting_down) {
                match manager.run_next_background_task().await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        tracing::error!(%error, "background task runner failed");
                        break;
                    }
                }
            }
        });
    }

    fn claim_background(&self) -> Result<Option<Claim>> {
        let mut active = self.inner.active_bg_task.lock().unwrap();
        let Some((task, checkpoint)) = self.store().claim_background_task()? else {
            return Ok(None);
        };
        let stop = Arc::new(AtomicBool::new(false));
        *active = Some(ActiveBgHandle {
            task_id: task.id,
            stop: stop.clone(),
            worker_task_id: None,
            intent: None,
            done: watch::channel(false).0,
        });
        Ok(Some(Claim {
            task,
            checkpoint,
            stop,
            _guard: ActiveGuard(self.clone()),
        }))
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
        if stop.load(Ordering::Acquire) {
            return Err(JobsError::Conflict("paused".into()));
        }
        if params.mode == CurationRunMode::FullRebuild && !checkpoint.initialized {
            self.store().reset_background_curation(task.id)?;
        }
        task.progress_total =
            task.progress_done + self.factor_store().curation_stats()?.pending_factors;
        let summary = serde_json::from_value(task.summary.clone())?;
        let run_id = self.store().start_background_wave(task.clone())?;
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

    async fn run_next_background_task(&self) -> Result<bool> {
        let Some(Claim {
            task,
            checkpoint,
            stop,
            _guard,
        }) = self.blocking(|m| m.claim_background()).await?
        else {
            return Ok(false);
        };
        let id = task.id;
        let prepared = self
            .blocking(move |m| m.prepare_wave(task, checkpoint, stop))
            .await;
        let mut timing = None;
        let result = match prepared {
            Err(error) => Err(error),
            Ok(wave) => {
                timing = Some((wave.start, wave.base_ms));
                let supervisor = self.inner.supervisor.lock().unwrap().clone();
                if let Some(sup) = supervisor {
                    wave.run_worker(self, sup).await
                } else {
                    self.blocking(move |m| wave.run_local(m))
                        .await
                        .map(|()| false)
                }
            }
        };
        self.blocking(move |m| m.finish_background(id, timing, result))
            .await
    }

    fn finish_background(
        &self,
        id: i64,
        timing: Option<(Instant, u64)>,
        result: Result<bool>,
    ) -> Result<bool> {
        use BackgroundTaskStatus::*;
        let mut task = self.store().get_background_task(id)?;
        let mut error = result.as_ref().err().map(ToString::to_string);
        let mut checkpoint = self.store().background_checkpoint(id)?;
        if let Some((start, base_ms)) = timing {
            task.active_ms = base_ms + start.elapsed().as_millis() as u64;
            if let Some(base) = checkpoint.wave.take() {
                let run_id = base.run_id;
                let status = self.reconcile_wave(&mut task, base)?;
                if status == CurationRunStatus::Running {
                    let message = error
                        .get_or_insert_with(|| "qworker exited before completing curation".into());
                    self.factor_store().fail_curation_run(run_id, message)?;
                } else if status == CurationRunStatus::Failed && error.is_none() {
                    error = Some("curation interrupted".into());
                }
            }
        }
        let mut active = self.inner.active_bg_task.lock().unwrap();
        let intent = active.as_ref().and_then(|h| h.intent);
        let drain = matches!(result, Ok(true))
            || self
                .inner
                .bg_shutdown
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(shutting_down);
        let (status, stage) = match intent {
            Some(BgStopIntent::Pause) => (Paused, "已暂停"),
            Some(BgStopIntent::Cancel) => (Cancelled, "已取消"),
            None if drain => (Queued, "服务重启待自动续跑"),
            None if error.is_some() => {
                task.error_message = error;
                (Failed, "执行失败")
            }
            None => {
                task.progress_done = task.progress_total;
                (Completed, "已完成")
            }
        };
        task.status = status;
        task.stage = stage.into();
        self.store().save_background_task(task, Some(checkpoint))?;
        active.take();
        Ok(!drain)
    }
}
