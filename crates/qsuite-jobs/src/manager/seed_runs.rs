use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_store::{StudySeedOptions, StudySeedRunRecord, StudySeedRunStatus as Status};
use qsuite_research::FactorResearchExt;
use std::sync::atomic::{AtomicBool, Ordering};
pub(super) struct ActiveSeedHandle {
    stop: Arc<AtomicBool>,
    cancel: watch::Sender<bool>,
}

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

impl JobManager {
    fn wake_seed_runner(&self) {
        self.inner.seed_wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        if !self.inner.cluster.is_serving() && !*self.inner.seed_shutdown.borrow() {
            let manager = self.clone();
            tokio::spawn(async move { manager.seed_loop(None).await });
        }
    }

    pub async fn start_study_seed(
        &self,
        target: String,
        options: StudySeedOptions,
        wait: bool,
    ) -> Result<StudySeedRunRecord> {
        let mut run = self
            .blocking(move |manager| {
                let run = manager
                    .factor_store()
                    .create_study_seed_run(Some(&target), &options)?;
                manager.wake_seed_runner();
                Ok(run)
            })
            .await?;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        while wait && matches!(run.status, Status::Queued | Status::Running) {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => break,
                _ = sleep(Duration::from_millis(150)) => {}
            }
            let id = run.id;
            run = self
                .blocking(move |m| Ok(m.factor_store().get_study_seed_run(id)?))
                .await?;
        }
        Ok(run)
    }

    pub async fn list_study_seed_runs(&self, target: String) -> Result<Vec<StudySeedRunRecord>> {
        self.blocking(move |m| {
            let store = m.factor_store();
            let study = store.resolve_study(Some(&target))?;
            Ok(store.list_study_seed_runs(study.id, usize::MAX)?)
        })
        .await
    }

    fn seed_store_for_target(&self, target: &str, id: i64) -> Result<FactorStore> {
        let store = self.factor_store();
        let study = store.resolve_study(Some(target))?;
        if store.get_study_seed_run(id)?.study_id != study.id {
            return Err(JobsError::NotFound("study seed run"));
        }
        Ok(store)
    }

    fn stop_seed_task(&self, id: i64) {
        if let Some(handle) = self.inner.active_seed_tasks.lock().unwrap().get(&id) {
            handle.stop.store(true, Ordering::Release);
            handle.cancel.send_replace(true);
        }
        self.inner.seed_retry_wakeup.notify_one();
    }

    pub fn stop_cancelled_seed_tasks(&self, study_id: i64) -> Result<()> {
        let ids: Vec<_> = self
            .inner
            .active_seed_tasks
            .lock()
            .unwrap()
            .keys()
            .copied()
            .collect();
        for id in ids {
            let run = self.factor_store().get_study_seed_run(id)?;
            if run.study_id == study_id && run.status == Status::Cancelled {
                self.stop_seed_task(id);
            }
        }
        self.inner.seed_retry_wakeup.notify_one();
        Ok(())
    }

    pub async fn cancel_study_seed_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        self.blocking(move |m| {
            let run = m
                .seed_store_for_target(&target, run_id)?
                .cancel_study_seed_run(run_id)?;
            if run.status == Status::Cancelled {
                m.stop_seed_task(run_id);
            }
            Ok(run)
        })
        .await
    }

    pub async fn retry_study_seed_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        self.blocking(move |m| {
            let run = m
                .seed_store_for_target(&target, run_id)?
                .retry_study_seed_run(run_id)?;
            m.inner.seed_retry_wakeup.notify_one();
            m.wake_seed_runner();
            Ok(run)
        })
        .await
    }

    pub(super) async fn seed_loop(&self, scheduler: Option<watch::Receiver<bool>>) {
        let fallback = scheduler.is_none();
        let mut shutdown = scheduler.unwrap_or_else(|| self.inner.seed_shutdown.subscribe());
        let _runner = self.inner.seed_runner.lock().await;
        let mut retries = HashMap::<i64, Instant>::new();
        while !shutting_down(&shutdown) {
            if fallback && self.inner.cluster.is_serving() {
                return;
            }
            let next = self
                .blocking(|m| Ok(m.factor_store().list_active_study_seed_runs()?))
                .await;
            let deadline = match next {
                Ok(runs) => {
                    if fallback && runs.is_empty() {
                        return;
                    }
                    retries.retain(|id, _| {
                        runs.iter()
                            .any(|r| r.id == *id && r.status == Status::Running)
                    });
                    let now = Instant::now();
                    if let Some(run) = runs
                        .into_iter()
                        .find(|r| retries.get(&r.id).is_none_or(|d| *d <= now))
                    {
                        retries.remove(&run.id);
                        let id = run.id;
                        match self.seed_attempt(run, &shutdown).await {
                            Ok(Some(delay)) => {
                                retries.insert(id, Instant::now() + delay);
                            }
                            Ok(None) => {}
                            Err(err) => {
                                eprintln!("study seed run {id}: {err}");
                                retries.insert(id, Instant::now() + Duration::from_secs(3));
                            }
                        }
                        continue;
                    }
                    retries.values().min().copied()
                }
                Err(err) => {
                    eprintln!("listing active study seed runs: {err}");
                    Some(Instant::now() + Duration::from_secs(3))
                }
            };
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return,
                _ = self.inner.seed_wake.notified() => {},
                _ = self.inner.seed_retry_wakeup.notified() => {},
                _ = wait_deadline(deadline), if deadline.is_some() => {}
            }
        }
    }

    async fn seed_attempt(
        &self,
        run: StudySeedRunRecord,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let id = run.id;
        let resume = run.status == Status::Running;
        let run = self
            .blocking(move |m| Ok(m.factor_store().mark_study_seed_run_running(id, resume)?))
            .await?;
        if run.status != Status::Running || shutting_down(shutdown) {
            return Ok(None);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        self.inner.active_seed_tasks.lock().unwrap().insert(
            id,
            ActiveSeedHandle {
                stop: stop.clone(),
                cancel,
            },
        );
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                m.with_backend(WorkloadId::SeedRun(id), rx, drain, None, |backend| {
                    Ok(m.factor_store().execute_study_seed_run_with_backend(
                        id,
                        backend,
                        Some(&stop),
                    )?)
                })
            }
        });
        tokio::pin!(work);
        let mut signal = shutdown.clone();
        let result = tokio::select! {
            result=&mut work=>result,
            _=shutdown_requested(&mut signal)=>{
                drain.store(true,Ordering::Release);
                stop.store(true,Ordering::Release);
                self.inner.cluster.changed();
                work.await
            }
        };
        self.inner.active_seed_tasks.lock().unwrap().remove(&id);
        if shutting_down(shutdown) {
            return Ok(None);
        }
        let Err(error) = result else { return Ok(None) };
        self.blocking(move |m| {
            let store = m.factor_store();
            let current = store.get_study_seed_run(id)?;
            if current.status != Status::Running {
                return Ok(None);
            }
            let delay = RETRY_SECONDS.get(current.consecutive_failures).copied();
            let saved =
                store.record_study_seed_run_failure(id, &error.to_string(), delay.is_none())?;
            Ok(delay
                .filter(|_| saved.status == Status::Running)
                .map(Duration::from_secs))
        })
        .await
    }
}
