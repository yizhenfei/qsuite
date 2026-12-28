use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{StudySeedOptions, StudySeedRunRecord, StudySeedRunStatus as Status};
use qsuite_research::FactorResearchExt;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

impl JobManager {
    pub async fn start_study_seed(
        &self,
        target: String,
        options: StudySeedOptions,
        wait: bool,
    ) -> Result<StudySeedRunRecord> {
        self.start_study_seed_for_actor(&TaskActor::Admin, target, options, wait)
            .await
    }

    pub async fn start_study_seed_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        options: StudySeedOptions,
        wait: bool,
    ) -> Result<StudySeedRunRecord> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let (mut run, standalone) = self
            .blocking(move |manager| {
                let run = manager
                    .factor_service()
                    .create_study_seed_run_with_submitter(
                        Some(&target),
                        &options,
                        submitter.as_deref(),
                    )?;
                let standalone = manager.wake_tasks();
                Ok((run, standalone))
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
                .blocking(move |m| Ok(m.factor_service().get_study_seed_run(id)?))
                .await?;
        }
        if wait
            && !shutting_down(&shutdown)
            && let Some(handle) = standalone
        {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => {}
                _ = handle => {}
            }
        }
        Ok(run)
    }

    pub async fn list_study_seed_runs(&self, target: String) -> Result<Vec<StudySeedRunRecord>> {
        self.blocking(move |m| {
            let store = m.factor_service();
            let study = store.resolve_study(Some(&target))?;
            Ok(store.list_study_seed_runs(study.id, usize::MAX)?)
        })
        .await
    }

    pub async fn get_study_seed_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        self.blocking(move |m| {
            let store = m.seed_store_for_target(&target, run_id)?;
            Ok(store.get_study_seed_run(run_id)?)
        })
        .await
    }

    fn seed_store_for_target(&self, target: &str, id: i64) -> Result<FactorService> {
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        if store.get_study_seed_run(id)?.study_id != study.id {
            return Err(JobsError::NotFound("study seed run"));
        }
        Ok(store)
    }

    pub fn stop_cancelled_seed_tasks(&self, study_id: i64) -> Result<()> {
        self.signal_cancelled(study_id)
    }

    pub async fn cancel_study_seed_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        self.cancel_study_seed_run_for_actor(&TaskActor::Admin, target, run_id)
            .await
    }

    pub async fn cancel_study_seed_run_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let store = m.factor_service();
            let study = store.resolve_study(Some(&target))?;
            m.cancel_for_actor(
                &actor,
                run_id,
                None,
                Some(qsuite_storage::tasks::TaskKind::Seed),
                Some(study.id),
            )?;
            Ok(store.get_study_seed_run(run_id)?)
        })
        .await
    }

    pub async fn retry_study_seed_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        self.retry_study_seed_run_for_actor(&TaskActor::Admin, target, run_id)
            .await
    }

    pub async fn retry_study_seed_run_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        run_id: i64,
    ) -> Result<StudySeedRunRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let store = m.seed_store_for_target(&target, run_id)?;
            let outcome = m.db_pool().write_tx(|tx| {
                let task = qsuite_storage::tasks::TaskStore::get_task_in(tx, run_id)?
                    .ok_or(JobsError::NotFound("study seed run"))?;
                if !actor.can_cancel_task(task.kind, task.submitted_by.as_deref()) {
                    return Err(JobsError::Forbidden(
                        "not authorized to retry this seed run".into(),
                    ));
                }
                let study = FactorService::resolve_study_in(tx, Some(&target))?;
                if task.study_id != Some(study.id) {
                    return Err(JobsError::NotFound("study seed run"));
                }
                if study.status != StudyStatus::Active {
                    return Err(JobsError::Conflict(format!(
                        "study {} is {} and read-only",
                        study.name, study.status
                    )));
                }
                if !study.can_sync_factors() {
                    return Err(JobsError::Conflict("study factor sync phase is locked".into()));
                }
                if task.status == qsuite_storage::tasks::TaskStatus::Running {
                    let (failures, segment_seq): (usize, i32) = tx.query_row(
                        "SELECT consecutive_failures, segment_seq FROM study_seed_runs WHERE task_id=?1",
                        [run_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?;
                    if segment_seq != study.current_segment_seq {
                        return Err(JobsError::Conflict("mining segment changed".into()));
                    }
                    if failures == 0 {
                        return Err(JobsError::Conflict("seed is not waiting to retry".into()));
                    }
                    let stamp = timestamp(Utc::now());
                    if tx.execute(
                        "UPDATE study_seed_runs SET consecutive_failures=0
                         WHERE task_id=?1 AND consecutive_failures>0
                           AND EXISTS (SELECT 1 FROM tasks WHERE task_id=?1 AND status='running')",
                        [run_id],
                    )? != 1
                    {
                        return Err(JobsError::Conflict("seed no longer waiting".into()));
                    }
                    tx.execute(
                        "UPDATE tasks SET error_message=NULL, wait_reason=NULL, wait_started_at=NULL, updated_at=?2
                         WHERE task_id=?1 AND status='running'",
                        rusqlite::params![run_id, stamp],
                    )?;
                    return Ok::<_, JobsError>(None);
                }
                Ok(Some(()))
            })?;
            if outcome.is_none() {
                let row = store.get_study_seed_run(run_id)?;
                m.notify_retry(run_id);
                return Ok(row);
            }
            let (new, _) = m.retry_for_actor_with_snapshot(
                &actor,
                run_id,
                &format!("seed-{}", Utc::now().timestamp_nanos_opt().unwrap()),
                None,
                |_, _| Ok(()),
            )?;
            m.wake_tasks();
            Ok(store.get_study_seed_run(new.task_id)?)
        })
        .await
    }

    pub(super) async fn seed_attempt(
        &self,
        id: i64,
        resume: bool,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let run = self
            .blocking(move |m| Ok(m.factor_service().mark_study_seed_run_running(id, resume)?))
            .await?;
        if run.status != Status::Running || shutting_down(shutdown) {
            return Ok(None);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = self.control.clone().unwrap();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                m.with_backend(WorkloadId::SeedRun(id), rx, drain, None, |backend| {
                    Ok(m.factor_service().execute_study_seed_run_with_backend(
                        id,
                        backend,
                        Some(&stop),
                    ))
                })
            }
        });
        tokio::pin!(work);
        let mut signal = shutdown.clone();
        let result = tokio::select! {
            result=&mut work=>result,
            _=super::control_requested(&mut control)=>{
                cancel.send_replace(true);stop.store(true,Ordering::Release);work.await
            },
            _=shutdown_requested(&mut signal)=>{
                drain.store(true,Ordering::Release);
                stop.store(true,Ordering::Release);
                self.inner.cluster.changed();
                work.await
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(None);
        }
        let (error, expired) = match result {
            Ok(Ok(_)) => return Ok(None),
            Ok(Err(error)) => {
                let expired = matches!(error, FactorServiceError::MarketLockTimeout(_));
                (error.into(), expired)
            }
            Err(error) => (error, false),
        };
        self.blocking(move |m| {
            let store = m.factor_service();
            let current = store.get_study_seed_run(id)?;
            if current.status != Status::Running {
                return Ok(None);
            }
            let delay = RETRY_SECONDS
                .get(current.consecutive_failures)
                .copied()
                .filter(|_| !expired);
            let saved =
                store.record_study_seed_run_failure(id, &error.to_string(), delay.is_none())?;
            Ok(delay
                .filter(|_| saved.status == Status::Running)
                .map(Duration::from_secs))
        })
        .await
    }
}
