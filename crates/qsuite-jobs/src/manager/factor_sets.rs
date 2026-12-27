use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{CreateStudyFactorSetInput, StudyFactorSetDetail};
use qsuite_research::FactorResearchExt;
use qsuite_storage::tasks::TaskStatus;
use rusqlite::OptionalExtension;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

impl TaskManager {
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
            let result = m.factor_service().create_study_factor_set_with_submitter(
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

    async fn stop_set_build(
        &self,
        actor: &TaskActor,
        target: String,
        set_id: i64,
        require_active: bool,
        wait_for_terminal: bool,
    ) -> Result<String> {
        let actor = actor.clone();
        let (target, task) = self
            .blocking(move |m| {
                if require_active {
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
                    return Ok((
                        cancelled.study_id.unwrap().to_string(),
                        Some(cancelled.task_id),
                    ));
                }
                let (study_id, active_task_id) = {
                    let conn = m.db_pool().read();
                    let study = FactorService::resolve_study_in(&conn, Some(&target))?;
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
                    let task_id: Option<i64> = conn
                        .query_row(
                            "SELECT fst.task_id
                             FROM study_factor_set_tasks fst
                             INNER JOIN tasks t ON t.task_id = fst.task_id
                             WHERE fst.set_id=?1 AND fst.study_id=?2
                               AND t.status IN ('queued','running','pausing','paused')
                             ORDER BY fst.task_id DESC LIMIT 1",
                            rusqlite::params![set_id, study.id],
                            |r| r.get(0),
                        )
                        .optional()?;
                    (study.id, task_id)
                };
                let target = study_id.to_string();
                if let Some(id) = active_task_id {
                    m.cancel_resolved_for_actor(
                        &actor,
                        None,
                        Some(qsuite_storage::tasks::TaskKind::FactorSet),
                        |tx| {
                            let study =
                                FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
                            if study.status != StudyStatus::Active
                                || !qsuite_factor_service::is_editable_study(&study)
                            {
                                return Err(JobsError::Conflict(format!(
                                    "study {} is {} and read-only",
                                    study.name, study.status
                                )));
                            }
                            Ok((id, Some(study.id)))
                        },
                    )?;
                    Ok((target, Some(id)))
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
        self.cancel_study_factor_set_for_actor(&TaskActor::Admin, target, set_id)
            .await
    }

    pub async fn cancel_study_factor_set_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        set_id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let target = self
            .stop_set_build(actor, target, set_id, true, false)
            .await?;
        self.blocking(move |m| {
            Ok(m.factor_service()
                .get_study_factor_set(Some(&target), set_id)?)
        })
        .await
    }

    pub async fn delete_study_factor_set(&self, target: String, set_id: i64) -> Result<bool> {
        let target = self
            .stop_set_build(&TaskActor::Admin, target, set_id, false, true)
            .await?;
        self.blocking(move |m| {
            Ok(m.factor_service()
                .delete_study_factor_set(Some(&target), set_id)?)
        })
        .await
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
