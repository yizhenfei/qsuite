use super::*;
use qsuite_data_engine::DataEngine;
use qsuite_factor_store::{
    CreateStudyCombineRunInput, StudyCombineRunDetail, StudyCombineRunRecord,
    StudyCombineRunStatus as Status,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CombineRunListFilter {
    Queued,
    Running,
    Completed,
    Cancelled,
    Failed,
    Ended,
}

struct TaskFailure {
    message: String,
    transient: bool,
}

impl JobManager {
    fn wake_combine_runner(&self) {
        self.inner.combine_wake.notify_one();
        if self.inner.supervisor.lock().unwrap().is_none() && !*self.inner.seed_shutdown.borrow() {
            let manager = self.clone();
            tokio::spawn(async move { manager.combine_loop(None).await });
        }
    }

    pub fn enqueue_post_advance_lgbm_eval(&self, study_id: i64, segment_seq: i32) {
        self.inner
            .pending_segment_evals
            .lock()
            .unwrap()
            .push_back((study_id, segment_seq));
        self.wake_combine_runner();
    }

    pub async fn start_study_combine(
        &self,
        target: String,
        input: CreateStudyCombineRunInput,
        wait: bool,
    ) -> Result<StudyCombineRunRecord> {
        let run = self
            .blocking(move |m| {
                let run = m
                    .factor_store()
                    .create_study_combine_run(Some(&target), &input)?;
                m.wake_combine_runner();
                Ok(run)
            })
            .await?;
        if !wait {
            return Ok(run);
        }
        let id = run.id;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        loop {
            let changed = self.inner.combine_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let run = self
                .blocking(move |m| Ok(m.factor_store().get_study_combine_run(id)?.run))
                .await?;
            if !matches!(run.status, Status::Queued | Status::Running) {
                return Ok(run);
            }
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return Ok(run),
                _ = changed => {}
            }
        }
    }

    pub async fn list_study_combine_runs(
        &self,
        target: String,
        status_filter: Option<CombineRunListFilter>,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        use CombineRunListFilter as Filter;
        self.blocking(move |m| {
            let store = m.factor_store();
            let study = store.resolve_study(Some(&target))?;
            let status = match status_filter {
                Some(Filter::Ended) => {
                    return Ok(store.list_ended_study_combine_runs(study.id, limit)?);
                }
                Some(Filter::Queued) => Some(Status::Queued),
                Some(Filter::Running) => Some(Status::Running),
                Some(Filter::Completed) => Some(Status::Completed),
                Some(Filter::Cancelled) => Some(Status::Cancelled),
                Some(Filter::Failed) => Some(Status::Failed),
                None => None,
            };
            Ok(store.list_study_combine_runs(study.id, status, limit)?)
        })
        .await
    }

    pub async fn get_study_combine_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunDetail> {
        self.blocking(move |m| {
            let store = m.factor_store();
            let study = store.resolve_study(Some(&target))?;
            let detail = store.get_study_combine_run(run_id)?;
            if detail.run.study_id != study.id {
                return Err(JobsError::NotFound("study combine run"));
            }
            Ok(detail)
        })
        .await
    }

    pub async fn cancel_study_combine_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunRecord> {
        self.blocking(move |m| {
            let run = m
                .factor_store()
                .cancel_study_combine_run(Some(&target), run_id)?;
            if run.status == Status::Cancelled {
                m.stop_combine_task(run_id);
            }
            Ok(run)
        })
        .await
    }

    fn stop_combine_task(&self, run_id: i64) {
        let active = *self.inner.active_combine_task.lock().unwrap();
        if let Some((id, task)) = active
            && id == run_id
            && let Some(supervisor) = self.inner.supervisor.lock().unwrap().as_ref()
        {
            supervisor.cancel(task);
        }
        if let Some((id, stop)) = self.inner.local_combine_task.lock().unwrap().as_ref()
            && *id == run_id
        {
            stop.store(true, Ordering::Release);
        }
        self.inner.combine_changed.notify_waiters();
        self.inner.combine_retry_wakeup.notify_one();
    }

    pub fn stop_cancelled_combine_tasks(&self, study_id: i64) -> Result<()> {
        let remote = self
            .inner
            .active_combine_task
            .lock()
            .unwrap()
            .map(|(id, _)| id);
        let local = self
            .inner
            .local_combine_task
            .lock()
            .unwrap()
            .as_ref()
            .map(|(id, _)| *id);
        if let Some(id) = remote.or(local) {
            let run = self.factor_store().get_study_combine_run(id)?.run;
            if run.study_id == study_id && run.status == Status::Cancelled {
                self.stop_combine_task(id);
            }
        }
        self.inner.combine_changed.notify_waiters();
        self.inner.combine_retry_wakeup.notify_one();
        Ok(())
    }

    pub(super) async fn combine_loop(&self, scheduler: Option<watch::Receiver<bool>>) {
        let fallback = scheduler.is_none();
        let mut shutdown = scheduler.unwrap_or_else(|| self.inner.seed_shutdown.subscribe());
        let _runner = self.inner.combine_runner.lock().await;
        let mut retries = HashMap::<i64, Instant>::new();
        while !shutting_down(&shutdown) {
            if fallback && self.inner.supervisor.lock().unwrap().is_some() {
                return;
            }
            let segment = self.inner.pending_segment_evals.lock().unwrap().pop_front();
            if let Some((study, seq)) = segment {
                if let Err(err) = self.evaluate_segment(study, seq).await {
                    eprintln!("study {study} segment {seq} LightGBM evaluation: {err}");
                }
                continue;
            }
            let now = Instant::now();
            retries.retain(|_, deadline| *deadline > now);
            let excluded: Vec<_> = retries.keys().copied().collect();
            let next = self
                .blocking(move |m| {
                    Ok(m.factor_store()
                        .next_pending_combine_run_excluding(&excluded)?)
                })
                .await;
            let deadline = match next {
                Ok(Some(run)) => {
                    if shutting_down(&shutdown)
                        || !self.inner.pending_segment_evals.lock().unwrap().is_empty()
                    {
                        continue;
                    }
                    let id = run.id;
                    match self.combine_attempt(run, &shutdown).await {
                        Ok(Some(delay)) => {
                            retries.insert(id, Instant::now() + delay);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            eprintln!("recording study combine run {id}: {err}");
                            retries.insert(id, Instant::now() + Duration::from_secs(3));
                        }
                    }
                    self.inner.combine_changed.notify_waiters();
                    continue;
                }
                Ok(None) if fallback && retries.is_empty() => return,
                Ok(None) => retries.values().min().copied(),
                Err(err) => {
                    eprintln!("listing study combine runs: {err}");
                    Some(Instant::now() + Duration::from_secs(3))
                }
            };
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return,
                _ = self.inner.combine_wake.notified() => {},
                _ = self.inner.combine_retry_wakeup.notified() => {},
                _ = wait_deadline(deadline), if deadline.is_some() => {}
            }
        }
    }

    async fn evaluate_segment(&self, study_id: i64, segment_seq: i32) -> Result<()> {
        let supervisor = self.inner.supervisor.lock().unwrap().clone();
        if let Some(supervisor) = supervisor {
            self.dispatch_combine_task(&supervisor, None, json!({
                "cmd":"run_study_segment_lgbm_eval", "study_id":study_id, "segment_seq":segment_seq
            })).await.map_err(|failure| JobsError::External(failure.message))
        } else {
            self.blocking(move |m| {
                m.factor_store().evaluate_accepted_lgbm_on_segment(
                    study_id,
                    segment_seq,
                    &mut DataEngine::new(m.inner.market_data.clone()),
                    &m.layout().models_artifacts_dir(),
                    m.inner.cfg.lightgbm_library_path.as_deref(),
                    None,
                )?;
                Ok(())
            })
            .await
        }
    }

    async fn combine_attempt(
        &self,
        run: StudyCombineRunRecord,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let id = run.id;
        let supervisor = self.inner.supervisor.lock().unwrap().clone();
        let result = if let Some(supervisor) = supervisor {
            self.dispatch_combine_task(
                &supervisor,
                Some(id),
                json!({"cmd":"run_study_combine","run_id":id}),
            )
            .await
        } else {
            let stop = Arc::new(AtomicBool::new(false));
            *self.inner.local_combine_task.lock().unwrap() = Some((id, stop.clone()));
            let result = self
                .blocking(move |m| {
                    m.factor_store().execute_study_combine_run(
                        id,
                        &mut DataEngine::new(m.inner.market_data.clone()),
                        &m.layout().models_artifacts_dir(),
                        m.inner.cfg.lightgbm_library_path.as_deref(),
                        None,
                        Some(&stop),
                    )?;
                    Ok(())
                })
                .await;
            self.inner.local_combine_task.lock().unwrap().take();
            result.map_err(|error| TaskFailure {
                message: error.to_string(),
                transient: false,
            })
        };
        if shutting_down(shutdown) {
            return Ok(None);
        }
        let Err(failure) = result else {
            return Ok(None);
        };
        self.blocking(move |m| {
            let delay = RETRY_SECONDS
                .get(run.consecutive_failures)
                .copied()
                .filter(|_| failure.transient);
            let saved = m.factor_store().record_combine_run_failure(
                id,
                &failure.message,
                delay.is_none(),
            )?;
            Ok(delay
                .filter(|_| saved.status == Status::Running)
                .map(Duration::from_secs))
        })
        .await
    }

    async fn dispatch_combine_task(
        &self,
        supervisor: &WorkerSupervisor,
        run_id: Option<i64>,
        command: Value,
    ) -> std::result::Result<(), TaskFailure> {
        let mut events = {
            let mut active = self.inner.active_combine_task.lock().unwrap();
            let (task, events) = supervisor.start(command);
            *active = run_id.map(|id| (id, task));
            events
        };
        let mut message = None;
        let mut exit = None;
        while let Some(event) = events.recv().await {
            match event {
                Event::Started(_) | Event::Progress(_) => {}
                Event::Log(line) => message = Some(line),
                Event::Finished(done) => {
                    exit = Some(done);
                    break;
                }
            }
        }
        if run_id.is_some() {
            self.inner.active_combine_task.lock().unwrap().take();
        }
        let mut transient = true;
        if let Some(exit) = exit {
            if exit.code == 0 {
                return Ok(());
            }
            transient = exit.code == 3
                && !matches!(
                    exit.error_kind.as_deref(),
                    Some("invalid" | "conflict" | "not_found")
                );
            message = exit
                .error
                .or(message)
                .or_else(|| Some(format!("qworker exited with code {}", exit.code)));
        }
        let message = message.unwrap_or_else(|| "qworker disconnected".into());
        transient &= !["insufficient history", "invalid combination", "LightGBM"]
            .iter()
            .any(|s| message.contains(s));
        Err(TaskFailure { message, transient })
    }
}
