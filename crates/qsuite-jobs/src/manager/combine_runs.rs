use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_store::{
    CreateStudyCombineRunInput, StudyCombineRunDetail, StudyCombineRunRecord,
    StudyCombineRunStatus as Status,
};
use qsuite_research::FactorResearchExt;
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

pub(super) struct ActiveCombineHandle {
    stop: Arc<AtomicBool>,
    cancel: watch::Sender<bool>,
}
impl ActiveCombineHandle {
    fn cancel(&self) {
        self.stop.store(true, Ordering::Release);
        self.cancel.send_replace(true);
    }
}

pub(super) struct SegmentEval {
    study_id: i64,
    segment_seq: i32,
    after_run: i64,
    ready_at: Instant,
    failures: usize,
}

fn retry_delay(error: &FactorStoreError, failures: usize) -> Option<Duration> {
    match error {
        FactorStoreError::Storage(_) => RETRY_SECONDS
            .get(failures)
            .copied()
            .map(Duration::from_secs),
        _ => None,
    }
}

impl JobManager {
    fn wake_combine_runner(&self) {
        self.inner.combine_wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        if !self.inner.cluster.is_serving() && !*self.inner.seed_shutdown.borrow() {
            let manager = self.clone();
            tokio::spawn(async move { manager.combine_loop(None).await });
        }
    }

    pub fn enqueue_post_advance_lgbm_eval(&self, study_id: i64, segment_seq: i32) -> Result<()> {
        let after_run = self.factor_store().latest_study_combine_run_id()?;
        self.inner
            .pending_segment_evals
            .lock()
            .unwrap()
            .push_back(SegmentEval {
                study_id,
                segment_seq,
                after_run,
                ready_at: Instant::now(),
                failures: 0,
            });
        self.wake_combine_runner();
        Ok(())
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
        if let Some((id, handle)) = self.inner.active_combine_task.lock().unwrap().as_ref()
            && *id == run_id
        {
            handle.cancel();
        }
        self.inner.combine_changed.notify_waiters();
        self.inner.combine_wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
    }

    pub fn stop_cancelled_combine_tasks(&self, study_id: i64) -> Result<()> {
        let local = self
            .inner
            .active_combine_task
            .lock()
            .unwrap()
            .as_ref()
            .map(|(id, _)| *id);
        if let Some(id) = local {
            let run = self.factor_store().get_study_combine_run(id)?.run;
            if run.study_id == study_id && run.status == Status::Cancelled {
                self.stop_combine_task(id);
            }
        }
        self.inner.combine_changed.notify_waiters();
        self.inner.combine_wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        Ok(())
    }

    fn ready_segment(
        &self,
        now: Instant,
        next_run: Option<i64>,
    ) -> (Option<usize>, Option<Instant>) {
        let queue = self.inner.pending_segment_evals.lock().unwrap();
        let ready = queue.iter().position(|segment| {
            segment.ready_at <= now && next_run.is_none_or(|id| id > segment.after_run)
        });
        (ready, queue.iter().map(|seg| seg.ready_at).min())
    }

    pub(super) async fn combine_loop(&self, scheduler: Option<watch::Receiver<bool>>) {
        let fallback = scheduler.is_none();
        let mut shutdown = scheduler.unwrap_or_else(|| self.inner.seed_shutdown.subscribe());
        let _runner = self.inner.combine_runner.lock().await;
        let mut retries = HashMap::<i64, Instant>::new();
        while !shutting_down(&shutdown) {
            if fallback && self.inner.cluster.is_serving() {
                return;
            }
            let next = self
                .blocking(|m| Ok(m.factor_store().list_active_study_combine_runs()?))
                .await;
            let deadline = match next {
                Ok(runs) => {
                    if shutting_down(&shutdown) {
                        return;
                    }
                    let now = Instant::now();
                    retries.retain(|id, deadline| {
                        *deadline > now && runs.iter().any(|run| run.id == *id)
                    });
                    let next = runs.into_iter().find(|r| !retries.contains_key(&r.id));
                    let (segment, segment_deadline) =
                        self.ready_segment(now, next.as_ref().map(|r| r.id));
                    if let Some(segment) = segment {
                        self.evaluate_segment(segment, &mut shutdown).await;
                        self.inner.autoscaler.wake.notify_one();
                        continue;
                    }
                    if let Some(run) = next {
                        let id = run.id;
                        match self.combine_attempt(run, &mut shutdown).await {
                            Ok(Some(delay)) => {
                                retries.insert(id, Instant::now() + delay);
                            }
                            Ok(None) => {}
                            Err(err) => {
                                eprintln!("recording study combine run {id}: {err}");
                                retries.insert(
                                    id,
                                    Instant::now() + Duration::from_secs(RETRY_SECONDS[0]),
                                );
                            }
                        }
                        self.inner.combine_changed.notify_waiters();
                        self.inner.autoscaler.wake.notify_one();
                        continue;
                    }
                    if fallback && retries.is_empty() && segment_deadline.is_none() {
                        return;
                    }
                    retries.values().copied().chain(segment_deadline).min()
                }
                Err(err) => {
                    eprintln!("listing study combine runs: {err}");
                    Some(Instant::now() + Duration::from_secs(RETRY_SECONDS[0]))
                }
            };
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return,
                _ = self.inner.combine_wake.notified() => {},
                _ = wait_deadline(deadline), if deadline.is_some() => {}
            }
        }
    }

    async fn evaluate_segment(&self, index: usize, shutdown: &mut watch::Receiver<bool>) {
        let (study_id, segment_seq) = {
            let queue = self.inner.pending_segment_evals.lock().unwrap();
            let segment = &queue[index];
            (segment.study_id, segment.segment_seq)
        };
        let rx = shutdown.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let work = self.blocking(move |m| {
            m.with_backend(
                WorkloadId::SegmentLgbmEval(study_id, segment_seq),
                rx,
                Arc::default(),
                None,
                |backend| {
                    Ok(m.factor_store()
                        .evaluate_accepted_lgbm_on_segment_with_backend(
                            study_id,
                            segment_seq,
                            backend,
                            &m.layout().models_artifacts_dir(),
                            Some(&flag),
                        ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = shutdown_requested(shutdown) => {
                stop.store(true, Ordering::Release);
                work.await
            }
        };
        if shutting_down(shutdown) {
            return;
        }
        let mut queue = self.inner.pending_segment_evals.lock().unwrap();
        let mut segment = queue.remove(index).expect("scheduled segment");
        let error = match result {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error,
            Err(error) => FactorStoreError::Storage(error.to_string()),
        };
        eprintln!("study {study_id} segment {segment_seq} LightGBM evaluation: {error}");
        if let Some(delay) = retry_delay(&error, segment.failures) {
            segment.failures += 1;
            segment.ready_at = Instant::now() + delay;
            queue.push_back(segment);
        }
    }

    async fn combine_attempt(
        &self,
        run: StudyCombineRunRecord,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let id = run.id;
        let stop = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        *self.inner.active_combine_task.lock().unwrap() = Some((
            id,
            ActiveCombineHandle {
                stop: stop.clone(),
                cancel: cancel.clone(),
            },
        ));
        let work = self.blocking(move |m| {
            let logged_waiting = AtomicBool::new(false);
            let store = m.factor_store();
            let on_waiting = Box::new(move || {
                if !logged_waiting.swap(true, Ordering::AcqRel) {
                    match store.record_study_combine_run_progress(
                        id,
                        0,
                        0,
                        "正在等待 qworker 算力节点就绪（若已启用弹性云算力将自动开机接入）...\n",
                    ) {
                        Ok(true) => {}
                        Ok(false) => {
                            cancel.send_replace(true);
                        }
                        Err(err) => {
                            eprintln!("recording study combine run {id} waiting status: {err}")
                        }
                    }
                }
            });
            m.with_backend(
                WorkloadId::CombineRun(id),
                rx,
                Arc::default(),
                Some(on_waiting),
                |backend| {
                    Ok(m.factor_store().execute_study_combine_run_with_backend(
                        id,
                        backend,
                        &m.layout().models_artifacts_dir(),
                        Some(&stop),
                    ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = shutdown_requested(shutdown) => {
                self.stop_combine_task(id);
                work.await
            }
        };
        self.inner.active_combine_task.lock().unwrap().take();
        if shutting_down(shutdown) {
            return Ok(None);
        }
        let error = match result {
            Ok(Ok(_)) => return Ok(None),
            Ok(Err(error)) => error,
            Err(error) => FactorStoreError::Storage(error.to_string()),
        };
        let delay = retry_delay(&error, run.consecutive_failures);
        self.blocking(move |m| {
            let saved = m.factor_store().record_study_combine_run_failure(
                id,
                &error.to_string(),
                delay.is_none(),
            )?;
            Ok(delay.filter(|_| saved.status == Status::Running))
        })
        .await
    }
}
