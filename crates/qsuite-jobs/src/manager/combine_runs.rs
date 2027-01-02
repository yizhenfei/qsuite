use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{
    CombineCalendarSource, CreateStudyCombineRunInput, StudyCombineRunDetail,
    StudyCombineRunRecord, StudyCombineRunStatus as Status,
};
use qsuite_research::FactorResearchExt;
use qsuite_storage::tasks::TaskCheckpoint;
use rusqlite::OptionalExtension;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

#[derive(Debug)]
pub(super) struct CombineCalendar(pub(super) DataStore);

impl CombineCalendarSource for CombineCalendar {
    fn current_snapshot(&self) -> Option<String> {
        self.0.current_manifest_id().ok().flatten()
    }

    fn cne5_observation_digest(
        &self,
        snapshot: &str,
        dates: &[TradeDate],
    ) -> std::result::Result<String, String> {
        let (_, market) = self
            .0
            .open_snapshot(Some(snapshot))
            .map_err(|e| e.to_string())?;
        market
            .read_manifest()
            .map_err(|e| e.to_string())?
            .cne5_observation_digest(dates)
    }

    fn trading_dates(&self, snapshot: Option<&str>) -> Option<Vec<TradeDate>> {
        // Read both metadata tables from one manifest. Never substitute the
        // current calendar for one pinned by a recovering task.
        let (_, market) = self.0.open_snapshot(snapshot).ok()?;
        let latest = market.read_manifest().ok()?.latest_trade_date().ok()?;
        let calendar = market.read_trading_calendar().ok()?;
        let dates = calendar.dates();
        Some(dates[..dates.partition_point(|&date| date <= latest)].to_vec())
    }
}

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

fn retry_delay(error: &FactorServiceError, failures: usize) -> Option<Duration> {
    match error {
        FactorServiceError::Storage(_) => RETRY_SECONDS
            .get(failures)
            .copied()
            .map(Duration::from_secs),
        _ => None,
    }
}

impl JobManager {
    /// A retry starts at zero with the frozen inputs and its own first binding.
    /// Recheck today's calendar outside the write transaction. The transaction
    /// validates authorization, state and equivalence to the frozen folds.
    pub(super) fn combine_retry_dates(
        &self,
        actor: &TaskActor,
        id: i64,
    ) -> Result<Option<Vec<TradeDate>>> {
        let owner: Option<Option<String>> = self
            .db_pool()
            .read()
            .query_row(
                "SELECT t.submitted_by FROM tasks t JOIN study_combine_runs r USING(task_id)
             WHERE t.task_id=?",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(owner) = owner else { return Ok(None) };
        if !actor.can_cancel_task(TaskKind::Combine, owner.as_deref()) {
            return Ok(None);
        }
        Ok(self.inner.combine_calendar.trading_dates(None))
    }

    pub async fn dry_run_study_combine(
        &self,
        target: String,
        input: CreateStudyCombineRunInput,
    ) -> Result<Value> {
        self.blocking(move |m| {
            m.validate_model_scope(
                &target,
                input.factor_set_id,
                input.combine_config.scope_universe.as_deref(),
            )?;
            Ok(m.factor_service()
                .dry_run_study_combine(Some(&target), &input)?)
        })
        .await
    }

    pub async fn start_study_combine(
        &self,
        target: String,
        input: CreateStudyCombineRunInput,
        wait: bool,
    ) -> Result<StudyCombineRunRecord> {
        self.start_study_combine_for_actor(&TaskActor::Admin, target, input, wait)
            .await
    }

    pub async fn start_study_combine_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        input: CreateStudyCombineRunInput,
        wait: bool,
    ) -> Result<StudyCombineRunRecord> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let (run, standalone) = self
            .blocking(move |m| {
                m.validate_model_scope(
                    &target,
                    input.factor_set_id,
                    input.combine_config.scope_universe.as_deref(),
                )?;
                let run = m.factor_service().create_study_combine_run_with_submitter(
                    Some(&target),
                    &input,
                    submitter.as_deref(),
                )?;
                let standalone = m.wake_tasks();
                Ok((run, standalone))
            })
            .await?;
        if !wait {
            return Ok(run);
        }
        let id = run.id;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        let run = loop {
            let changed = self.inner.combine_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let run = self
                .blocking(move |m| Ok(m.factor_service().get_study_combine_run(id)?.run))
                .await?;
            if !matches!(run.status, Status::Queued | Status::Running) {
                break run;
            }
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return Ok(run),
                _ = changed => {}
            }
        };
        if !shutting_down(&shutdown)
            && let Some(handle) = standalone
        {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => {}
                _ = handle => {}
            }
        }
        Ok(run)
    }

    pub async fn list_study_combine_runs(
        &self,
        target: String,
        status_filter: Option<CombineRunListFilter>,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_study_combine_runs_filtered(target, status_filter, None, limit, 0)
            .await
    }

    pub async fn list_study_combine_runs_filtered(
        &self,
        target: String,
        status_filter: Option<CombineRunListFilter>,
        search: Option<String>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_study_combine_runs_with_meta(
            target,
            status_filter,
            search,
            Vec::new(),
            true,
            limit,
            offset,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn list_study_combine_runs_with_meta(
        &self,
        target: String,
        status_filter: Option<CombineRunListFilter>,
        search: Option<String>,
        tags: Vec<String>,
        include_archived: bool,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        use CombineRunListFilter as Filter;
        self.blocking(move |m| {
            let store = m.factor_service();
            let study = store.resolve_study(Some(&target))?;
            let status = match status_filter {
                Some(Filter::Ended) => {
                    let all = store.list_study_combine_runs_with_meta(
                        study.id,
                        None,
                        search.as_deref(),
                        &tags,
                        include_archived,
                        usize::MAX,
                        0,
                    )?;
                    return Ok(all
                        .into_iter()
                        .filter(|r| {
                            matches!(
                                r.status,
                                Status::Completed | Status::Cancelled | Status::Failed
                            )
                        })
                        .skip(offset)
                        .take(limit)
                        .collect());
                }
                Some(Filter::Queued) => Some(Status::Queued),
                Some(Filter::Running) => Some(Status::Running),
                Some(Filter::Completed) => Some(Status::Completed),
                Some(Filter::Cancelled) => Some(Status::Cancelled),
                Some(Filter::Failed) => Some(Status::Failed),
                None => None,
            };
            Ok(store.list_study_combine_runs_with_meta(
                study.id,
                status,
                search.as_deref(),
                &tags,
                include_archived,
                limit,
                offset,
            )?)
        })
        .await
    }

    pub async fn update_study_combine_run_meta(
        &self,
        target: String,
        run_id: i64,
        input: qsuite_factor_service::UpdateAssetMetaInput,
    ) -> Result<StudyCombineRunRecord> {
        self.blocking(move |m| {
            Ok(m.factor_service()
                .update_study_combine_run_meta(Some(&target), run_id, &input)?)
        })
        .await
    }

    pub async fn get_study_combine_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunDetail> {
        self.blocking(move |m| {
            let store = m.factor_service();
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
        self.cancel_study_combine_run_for_actor(&TaskActor::Admin, target, run_id)
            .await
    }

    pub async fn cancel_study_combine_run_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let store = m.factor_service();
            let study = store.resolve_study(Some(&target))?;
            m.cancel_for_actor(
                &actor,
                run_id,
                None,
                Some(qsuite_storage::tasks::TaskKind::Combine),
                Some(study.id),
            )?;
            Ok(store.get_study_combine_run(run_id)?.run)
        })
        .await
    }

    pub fn stop_cancelled_combine_tasks(&self, study_id: i64) -> Result<()> {
        self.signal_cancelled(study_id)
    }

    pub(super) async fn segment_eval_attempt(
        &self,
        task_id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
        failures: usize,
    ) -> Result<Option<Duration>> {
        let rec = self
            .blocking(move |m| Ok(m.factor_service().get_segment_eval_task(task_id)?))
            .await?;
        let study_id = rec.study_id;
        let segment_seq = rec.segment_seq;
        let frozen_ids = rec.factor_ids;
        let cursor_json = serde_json::json!({
            "study_id": study_id,
            "segment_seq": segment_seq,
            "factor_ids": frozen_ids,
        })
        .to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let abort = cancel_tx.clone();
        let flag = stop.clone();
        let ctx_for_work = ctx.clone();
        let work = self.blocking(move |m| {
            let store = m.factor_service();
            let pool = m.db_pool().clone();
            let mut on_model = |factor_id: i64,
                                done: usize,
                                total: usize,
                                report: &qsuite_factor_types::eval::FactorEvalReport|
             -> std::result::Result<bool, FactorServiceError> {
                let (prev_seq, snapshot_ref): (i64, Option<String>) = pool
                    .read()
                    .query_row(
                        "SELECT commit_seq, snapshot_ref FROM task_checkpoints WHERE task_id=?",
                        [task_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| FactorServiceError::Storage(e.to_string()))?
                    .unwrap_or((0, None));
                let cp = TaskCheckpoint {
                    task_id,
                    commit_seq: prev_seq + 1,
                    schema_version: 1,
                    snapshot_ref,
                    artifact_refs: None,
                    cursor_json: cursor_json.clone(),
                    updated_at: timestamp(Utc::now()),
                };
                let ok = ctx_for_work
                    .commit_step(&cp, |tx| {
                        let study = FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
                        if study.status != StudyStatus::Active
                            || segment_seq > study.current_segment_seq
                        {
                            return Err(JobsError::Conflict("study closed or segment locked".into()));
                        }
                        FactorService::save_factor_eval_in_study_in(
                            tx,
                            study_id,
                            Some(segment_seq),
                            &factor_id.to_string(),
                            report,
                        )?;
                        tx.execute(
                            "UPDATE tasks SET progress_done=?1, progress_total=?2, progress_unit='模型', updated_at=?3
                             WHERE task_id=?4 AND status='running'",
                            rusqlite::params![done as i64, total as i64, &cp.updated_at, task_id],
                        )?;
                        Ok(())
                    })
                    .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
                Ok(ok)
            };
            m.with_backend(
                WorkloadId::SegmentLgbmEval(task_id, study_id, segment_seq),
                cancel_rx,
                Arc::default(),
                None,
                |backend| {
                    Ok(store.evaluate_frozen_lgbm_on_segment_with_backend(
                        study_id,
                        segment_seq,
                        &frozen_ids,
                        backend,
                        &m.layout().blobs_dir(),
                        Some(&stop),
                        &mut on_model,
                    ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = shutdown_requested(shutdown) => {
                abort.send_replace(true);
                flag.store(true, Ordering::Release);
                work.await
            }
            _ = super::control_requested(&mut control) => {
                abort.send_replace(true);
                flag.store(true, Ordering::Release);
                work.await
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(None);
        }
        let error = match result {
            Ok(Ok(_)) => return Ok(None),
            Ok(Err(error)) => error,
            Err(error) => FactorServiceError::Storage(error.to_string()),
        };
        let delay = retry_delay(&error, failures);
        let msg = error.to_string();
        let saved_msg = msg.clone();
        self.blocking(move |m| {
            m.factor_service()
                .record_segment_eval_failure(task_id, &saved_msg)?;
            Ok(())
        })
        .await?;
        if delay.is_some() {
            Ok(delay)
        } else {
            Err(JobsError::External(msg))
        }
    }

    pub(super) async fn combine_attempt(
        &self,
        run: StudyCombineRunRecord,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let id = run.id;
        let stop = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = self.control.clone().unwrap();
        let abort = cancel.clone();
        let flag = stop.clone();
        let work = self.blocking(move |m| {
            let logged_waiting = AtomicBool::new(false);
            let store = m.factor_service();
            let on_waiting = Box::new(move |is_waiting: bool| {
                if is_waiting && !logged_waiting.swap(true, Ordering::AcqRel) {
                    match store.record_study_combine_run_progress(
                        id,
                        0,
                        0,
                        "正在等待 qworker 计算资源，详情见任务中心。\n",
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
                    Ok(m.factor_service().execute_study_combine_run_with_backend(
                        id,
                        backend,
                        &m.layout().blobs_dir(),
                        Some(&stop),
                    ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = shutdown_requested(shutdown) => {
                abort.send_replace(true);
                flag.store(true, Ordering::Release);
                work.await
            }
            _ = super::control_requested(&mut control) => {
                abort.send_replace(true);
                flag.store(true, Ordering::Release);
                work.await
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(None);
        }
        let error = match result {
            Ok(Ok(_)) => return Ok(None),
            Ok(Err(error)) => error,
            Err(error) => FactorServiceError::Storage(error.to_string()),
        };
        let delay = retry_delay(&error, run.consecutive_failures);
        self.blocking(move |m| {
            let saved = m.factor_service().record_study_combine_run_failure(
                id,
                &error.to_string(),
                delay.is_none(),
            )?;
            Ok(delay.filter(|_| saved.status == Status::Running))
        })
        .await
    }
}
