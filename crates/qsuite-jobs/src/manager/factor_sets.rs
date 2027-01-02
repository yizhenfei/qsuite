use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{CreateStudyFactorSetInput, StudyFactorSetDetail};
use qsuite_research::FactorResearchExt;
use qsuite_storage::tasks::TaskStatus;
use rusqlite::OptionalExtension;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

impl TaskManager {
    pub async fn import_arena_snapshot_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        input: qsuite_factor_service::ArenaSnapshotRequest,
    ) -> Result<qsuite_factor_service::ArenaSnapshotReport> {
        let submitted_by = actor.submitted_by().map(str::to_owned);
        self.blocking(move |m| {
            let report = m.factor_service().import_arena_snapshot_with_submitter(
                &target,
                &input,
                submitted_by.as_deref(),
            )?;
            if !report.rebuilds.is_empty() {
                m.wake_tasks();
            }
            Ok(report)
        })
        .await
    }

    pub async fn create_study_factor_set(
        &self,
        target: String,
        input: CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.create_study_factor_set_for_actor(&TaskActor::Admin, target, input)
            .await
    }

    pub async fn create_study_factor_set_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        input: CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        let submitter = actor.submitted_by().map(str::to_owned);
        self.blocking(move |m| {
            let store = m.factor_set_screening_service(&target, &input.spec)?;
            if let Some(scope) = input.spec.scope_universe.as_deref() {
                m.validate_model_scope(&target, None, Some(scope))?;
            }
            let result = store.create_study_factor_set_with_submitter(
                Some(&target),
                &input,
                submitter.as_deref(),
            )?;
            if result.set.build_task_id.is_some() {
                m.wake_tasks();
            }
            Ok(result)
        })
        .await
    }

    pub async fn cancel_study_factor_set(
        &self,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        self.cancel_study_factor_set_for_actor(&TaskActor::Admin, target, set_id)
            .await
    }

    pub async fn cancel_study_factor_set_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let actor = actor.clone();
        let target = self
            .blocking(move |m| {
                let cancelled = m.cancel_resolved_for_actor(
                    &actor,
                    None,
                    Some(qsuite_storage::tasks::TaskKind::FactorSet),
                    |tx| {
                        let study = FactorService::resolve_study_in(tx, Some(&target))?;
                        let exists: Option<i64> = tx
                            .query_row(
                                "SELECT id FROM study_factor_sets WHERE id=?1 AND study_id=?2",
                                rusqlite::params![set_id, study.id],
                                |r| r.get(0),
                            )
                            .optional()?;
                        if exists.is_none() {
                            return Err(JobsError::NotFound("study factor set"));
                        }
                        let task_id: Option<i64> = tx.query_row(
                            "SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=?1 AND study_id=?2",
                            rusqlite::params![set_id, study.id],
                            |r| r.get(0),
                        )?;
                        let id = task_id.ok_or_else(|| {
                            JobsError::Conflict("factor set has no active build".into())
                        })?;
                        Ok((id, Some(study.id)))
                    },
                )?;
                Ok(cancelled.study_id.unwrap().to_string())
            })
            .await?;
        self.blocking(move |m| {
            Ok(m.factor_service()
                .get_study_factor_set(Some(&target), set_id)?)
        })
        .await
    }

    pub async fn delete_study_factor_set(&self, target: String, set_id: i64) -> Result<bool> {
        let wait_ids = self
            .blocking(move |m| {
                let stamp = timestamp(Utc::now());
                let (study_id, wait_ids, ended_epochs, any_cancelled) =
                    m.db_pool().write_tx(|tx| {
                        let (study_id, cancelled) =
                            FactorService::cancel_and_delete_study_factor_set_in(
                                tx,
                                Some(&target),
                                set_id,
                                &stamp,
                            )?;
                        let mut wait_ids = Vec::new();
                        let mut ended_epochs = Vec::new();
                        let any_cancelled = !cancelled.is_empty();
                        for task in cancelled {
                            if task.status == TaskStatus::Cancelling {
                                let is_active =
                                    m.inner.active.lock().unwrap().contains_key(&task.task_id);
                                if !is_active && m.inner.scheduler.try_lock().is_ok() {
                                    qsuite_storage::tasks::TaskStore::transition_task_state_in(
                                        tx,
                                        task.task_id,
                                        task.state_version,
                                        TaskStatus::Cancelled,
                                        &stamp,
                                    )?;
                                    tx.execute(
                                        "DELETE FROM task_resource_waits WHERE task_id = ?1",
                                        [task.task_id],
                                    )?;
                                    ended_epochs.push((task.task_id, task.run_epoch));
                                } else {
                                    wait_ids.push(task.task_id);
                                }
                            } else {
                                tx.execute(
                                    "DELETE FROM task_resource_waits WHERE task_id = ?1",
                                    [task.task_id],
                                )?;
                            }
                        }
                        Ok::<_, JobsError>((study_id, wait_ids, ended_epochs, any_cancelled))
                    })?;
                for (tid, epoch) in ended_epochs {
                    m.inner.cluster.end_epoch(tid, epoch);
                }
                if any_cancelled {
                    m.signal_cancelled(study_id)?;
                }
                Ok(wait_ids)
            })
            .await?;
        for tid in wait_ids {
            self.wait_control(tid).await?;
        }
        Ok(true)
    }

    pub async fn retry_study_factor_set(
        &self,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        self.retry_study_factor_set_for_actor(&TaskActor::Admin, target, set_id)
            .await
    }

    pub async fn retry_study_factor_set_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let store = m.factor_service();
            let (study_id, id, wake_backoff) = {
                let conn = m.db_pool().read();
                let study = FactorService::resolve_study_in(&conn, Some(&target))?;
                let exists: Option<i64> = conn
                    .query_row(
                        "SELECT id FROM study_factor_sets WHERE id=?1 AND study_id=?2",
                        rusqlite::params![set_id, study.id],
                        |r| r.get(0),
                    )
                    .optional()?;
                if exists.is_none() {
                    return Err(JobsError::NotFound("study factor set"));
                }
                let task_id: Option<i64> = conn.query_row(
                    "SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=?1 AND study_id=?2",
                    rusqlite::params![set_id, study.id],
                    |r| r.get(0),
                )?;
                let id = task_id
                    .ok_or_else(|| JobsError::Conflict("factor set has no build task".into()))?;
                let task = conn
                    .query_row(
                        "SELECT * FROM tasks WHERE task_id=?1",
                        [id],
                        qsuite_storage::tasks::TaskRecord::from_row,
                    )
                    .optional()?
                    .ok_or(JobsError::NotFound("task"))?;
                if !actor.can_cancel_task(task.kind, task.submitted_by.as_deref()) {
                    return Err(JobsError::Forbidden(
                        "not authorized to retry this factor set build".into(),
                    ));
                }
                if study.status != StudyStatus::Active {
                    return Err(JobsError::Conflict(format!(
                        "study {} is {} and read-only",
                        study.name, study.status
                    )));
                }
                if !qsuite_factor_service::is_editable_study(&study) {
                    return Err(JobsError::Conflict(
                        "factor sets are read-only in this study phase".into(),
                    ));
                }
                match task.status {
                    TaskStatus::Running if task.wait_reason.as_deref() == Some("backoff") => {
                        (study.id, id, true)
                    }
                    TaskStatus::Failed | TaskStatus::Cancelled => (study.id, id, false),
                    _ => {
                        return Err(JobsError::Conflict(
                            "factor set build cannot be retried".into(),
                        ));
                    }
                }
            };
            if wake_backoff {
                m.notify_retry(id);
            } else {
                m.retry_for_actor_with_snapshot(
                    &actor,
                    id,
                    &format!("factor-set-{}", Utc::now().timestamp_nanos_opt().unwrap()),
                    None,
                    |_, _| Ok(()),
                )?;
                m.wake_tasks();
            }
            Ok(store.get_study_factor_set(Some(&study_id.to_string()), set_id)?)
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
                let pace = m.inner.rolling_estimates.attempt(id, ctx.task.run_epoch);
                m.with_backend(WorkloadId::FactorSetBuild(id), rx, drain, None, |backend| {
                    Ok(m.factor_service()
                        .with_factor_set_clock(id, ctx.task.run_epoch, ctx.started)
                        .execute_study_factor_set_build_with_backend(
                            id,
                            backend,
                            Some(&stop),
                            &mut |stage, done, total| {
                                // Rolling progress is committed together with its checkpoint.
                                if stage == qsuite_factor_service::ROLLING_STAGE {
                                    pace.observe(done, total, std::time::Instant::now());
                                    return Ok(());
                                }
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
            Err(FactorServiceError::Storage(error))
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
