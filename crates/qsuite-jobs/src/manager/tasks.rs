use super::*;
use TaskStatus::*;
use qsuite_storage::{
    StorageError,
    tasks::{TaskCheckpoint, TaskKind, TaskPriority, TaskRecord, TaskStatus, TaskStore},
};
use rusqlite::{OptionalExtension, Transaction, params};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MiningLlmReconcileAction {
    DiscardAndResume,
    Abort,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ControlSignal {
    Run,
    Pause,
    Cancel,
}
#[derive(Clone, Copy, Debug)]
pub struct TaskCapabilities {
    pub supports_pause: bool,
    pub supports_resume: bool,
}
#[derive(Debug)]
pub enum TaskOutcome {
    Completed,
    Failed(String),
    Interrupted,
}
pub trait TaskExecutor: Send + Sync {
    fn kind(&self) -> TaskKind;
    fn capabilities(&self) -> TaskCapabilities;
    fn run(
        &self,
        ctx: TaskContext,
        checkpoint: Option<TaskCheckpoint>,
    ) -> impl Future<Output = TaskOutcome> + Send;
}
#[derive(Clone)]
pub struct TaskContext {
    pub task: TaskRecord,
    pub(super) manager: TaskManager,
    shutdown: watch::Receiver<bool>,
}
fn now() -> String {
    timestamp(Utc::now())
}
fn conflict(id: i64) -> JobsError {
    StorageError::TaskConflict(id).into()
}
fn current(tx: &Transaction<'_>, id: i64) -> Result<TaskRecord> {
    TaskStore::get_task_in(tx, id)?.ok_or(JobsError::NotFound("task"))
}
impl TaskContext {
    pub fn control_signal(&self) -> watch::Receiver<ControlSignal> {
        self.manager.control.clone().unwrap()
    }
    pub async fn acquire_llm_permit(&self, id: &str) -> Result<crate::LlmPermit> {
        let mut rx = self.control_signal();
        tokio::select! {
            biased;
            _=rx.wait_for(|s| *s!=ControlSignal::Run)=>Err(conflict(self.task.task_id)),
            p=self.manager.store().permits.acquire(id)=>p,
        }
    }
    fn display(&self, columns: &str, values: impl rusqlite::Params) -> Result<()> {
        self.manager.db_pool().write_tx(|tx| {
            let sql = format!("UPDATE tasks SET {columns},updated_at=?3 WHERE task_id=?4");
            tx.execute(&sql, values)?;
            Ok(())
        })
    }
    pub fn update_stage(&self, stage: &str, progress_unit: &str) -> Result<()> {
        self.display(
            "stage=?1,progress_unit=?2,progress_done=0,progress_total=NULL",
            params![stage, progress_unit, now(), self.task.task_id],
        )
    }
    pub fn report_progress(&self, done: i64, total: Option<i64>) -> Result<()> {
        if done < 0 || total.is_some_and(|t| t < done) {
            return Err(JobsError::Invalid("invalid task progress".into()));
        }
        self.display(
            "progress_done=?1,progress_total=?2",
            params![done, total, now(), self.task.task_id],
        )
    }
    pub fn set_wait_reason(&self, reason: Option<&str>) -> Result<()> {
        let ts = now();
        self.manager.db_pool().write_tx(|tx| {
            tx.execute(
                "UPDATE tasks
                 SET wait_reason = ?1,
                     wait_started_at = CASE WHEN wait_reason IS ?1 THEN wait_started_at ELSE ?2 END,
                     updated_at = ?3
                 WHERE task_id = ?4
                   AND run_epoch = ?5
                   AND status = 'running'
                   AND wait_reason IS NOT ?1",
                params![
                    reason,
                    reason.map(|_| ts.as_str()),
                    ts,
                    self.task.task_id,
                    self.task.run_epoch
                ],
            )?;
            Ok(())
        })
    }
    pub fn commit_step(
        &self,
        checkpoint: &TaskCheckpoint,
        write: impl FnOnce(&Transaction<'_>) -> Result<()>,
    ) -> Result<bool> {
        if checkpoint.task_id != self.task.task_id {
            return Err(conflict(self.task.task_id));
        }
        self.manager.inner.base_pool.write_tx(|tx|{
            if !TaskStore::upsert_checkpoint_in(tx,self.task.run_epoch,checkpoint)? {return Ok(false)}
            write(tx)?;
            tx.execute("INSERT INTO task_events(task_id,run_epoch,event_kind,created_at) VALUES(?,?,'checkpoint',?)",params![self.task.task_id,self.task.run_epoch,now()])?;
            Ok(true)
        })
    }
}

const FACTOR_SET_INPUTS:&str="SELECT json_object('set_id',fst.set_id,'segment',fst.segment_seq,'spec',s.spec_json)
    FROM study_factor_set_tasks fst JOIN study_factor_sets s ON s.id=fst.set_id WHERE fst.task_id=?";
struct Business(TaskKind);
impl TaskExecutor for Business {
    fn kind(&self) -> TaskKind {
        self.0
    }
    fn capabilities(&self) -> TaskCapabilities {
        let pause = matches!(self.0, TaskKind::Curation);
        TaskCapabilities {
            supports_pause: pause,
            supports_resume: pause,
        }
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let run = async {
            let (stage, unit) = match self.0 {
                TaskKind::Mining => ("生成候选", "轮"),
                TaskKind::FactorSet => ("准备指纹", "因子"),
                TaskKind::Gru => ("训练与评测", "试验"),
                TaskKind::Seed => ("扫描候选", "因子"),
                TaskKind::Curation => ("准备范围", "因子"),
                TaskKind::Combine => ("样本准备", "折"),
                TaskKind::Backtest => ("准备数据", "交易日"),
                TaskKind::FactorEval => ("单因子评测", "因子"),
            };
            if self.0 == TaskKind::Gru {
                ctx.display("stage=?1,progress_unit=?2", params![stage, unit, now(), id])?;
            } else if checkpoint.is_none() || self.0 == TaskKind::Backtest {
                ctx.update_stage(stage, unit)?;
            }
            if self.0 == TaskKind::FactorSet && checkpoint.is_none() {
                let cursor_json =
                    manager
                        .db_pool()
                        .read()
                        .query_row(FACTOR_SET_INPUTS, [id], |r| r.get(0))?;
                if !ctx.commit_step(
                    &TaskCheckpoint {
                        task_id: id,
                        commit_seq: 1,
                        schema_version: 1,
                        snapshot_ref: None,
                        artifact_refs: None,
                        cursor_json,
                        updated_at: now(),
                    },
                    |_| Ok(()),
                )? {
                    return Err(conflict(id));
                }
            }
            if self.0 == TaskKind::Backtest {
                let task = manager.backtest_store().get_backtest_task(id)?;
                let inputs = backtest_inputs(&task);
                if let Some(cp) = checkpoint {
                    if serde_json::from_str::<serde_json::Value>(&cp.cursor_json)? != inputs {
                        return Err(JobsError::Invalid("backtest inputs changed".into()));
                    }
                } else {
                    ctx.commit_step(
                        &TaskCheckpoint {
                            task_id: id,
                            commit_seq: 1,
                            schema_version: 1,
                            snapshot_ref: None,
                            artifact_refs: None,
                            cursor_json: inputs.to_string(),
                            updated_at: now(),
                        },
                        |_| Ok(()),
                    )?;
                }
                manager.run_backtest(id, &mut shutdown).await?;
            } else if self.0 == TaskKind::Gru {
                manager.run_gru(id, &ctx, &mut shutdown).await?;
            } else if self.0 == TaskKind::Curation {
                manager
                    .run_background(id, checkpoint, &mut shutdown)
                    .await?;
            } else if self.0 == TaskKind::FactorEval {
                manager.run_factor_eval(id, &ctx, &mut shutdown).await?;
            } else if self.0 == TaskKind::Mining {
                let job = manager.execution_state(id).await?;
                manager.run_job_inner(job, shutdown, &ctx).await?;
            } else {
                let mut failures = 0;
                let mut resume = ctx.task.run_epoch > 1;
                let mut stop = ctx.control_signal();
                loop {
                    if shutting_down(&shutdown) || *stop.borrow() != ControlSignal::Run {
                        break;
                    }
                    let mut retry = manager.inner.retry_signal.subscribe();
                    let delay = match self.0 {
                        TaskKind::FactorSet => {
                            manager
                                .factor_set_attempt(id, &ctx, &mut shutdown, failures)
                                .await?
                        }
                        TaskKind::Seed => manager.seed_attempt(id, resume, &shutdown).await?,
                        _ => {
                            let run = manager
                                .blocking(move |m| {
                                    Ok(m.factor_store().get_study_combine_run(id)?.run)
                                })
                                .await?;
                            manager.combine_attempt(run, &mut shutdown).await?
                        }
                    };
                    let Some(delay) = delay else { break };
                    failures += 1;
                    resume = true;
                    ctx.set_wait_reason(Some("backoff"))?;
                    let interrupted = tokio::select! {
                        _=sleep(delay)=>false,
                        _=stop.wait_for(|s| *s!=ControlSignal::Run)=>true,
                        _=shutdown_requested(&mut shutdown)=>true,
                        _=wait_retry(id,&mut retry)=>false,
                    };
                    ctx.set_wait_reason(None)?;
                    if interrupted {
                        break;
                    }
                }
            }
            Ok::<_, JobsError>(())
        };
        match run.await {
            Err(e) => TaskOutcome::Failed(e.to_string()),
            Ok(()) if shutting_down(&ctx.shutdown) => TaskOutcome::Interrupted,
            Ok(()) => TaskOutcome::Completed,
        }
    }
}

impl TaskManager {
    pub fn task(&self, id: i64) -> Result<TaskRecord> {
        self.db_pool()
            .read()
            .query_row(
                "SELECT * FROM tasks WHERE task_id=?",
                [id],
                TaskRecord::from_row,
            )
            .optional()?
            .ok_or(JobsError::NotFound("task"))
    }
    pub fn pause(&self, id: i64, version: i64) -> Result<TaskRecord> {
        self.change(id, Some(version), Pausing)
    }
    pub fn resume(&self, id: i64, version: i64) -> Result<TaskRecord> {
        self.change(id, Some(version), Queued)
    }
    pub(super) fn resume_with_snapshot<T, F>(
        &self,
        id: i64,
        version: i64,
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        self.change_with_snapshot(id, Some(version), Queued, read)
    }
    pub fn cancel(&self, id: i64, version: i64) -> Result<TaskRecord> {
        self.change(id, Some(version), Cancelling)
    }
    pub(super) fn signal(&self, id: i64, s: ControlSignal) {
        if let Some(sender) = self.inner.active.lock().unwrap().get(&id) {
            sender.send_if_modified(|old| {
                if *old != ControlSignal::Cancel && *old != s {
                    *old = s;
                    true
                } else {
                    false
                }
            });
        }
        self.inner.cancellation.send_replace(());
        self.inner.cluster.changed();
    }
    pub(super) fn cancel_current(&self, id: i64) -> Result<TaskRecord> {
        self.change(id, None, Cancelling)
    }
    pub(super) fn pause_current(&self, id: i64) -> Result<TaskRecord> {
        self.change(id, None, Pausing)
    }
    fn change(&self, id: i64, expected: Option<i64>, action: TaskStatus) -> Result<TaskRecord> {
        self.change_with_snapshot(id, expected, action, |_, _| Ok(()))
            .map(|(task, _)| task)
    }
    pub(super) fn change_with_snapshot<T, F>(
        &self,
        id: i64,
        expected: Option<i64>,
        action: TaskStatus,
        mut read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        let (task, snap) = self.db_pool().write_tx(|tx| {
            let task = current(tx, id)?;
            let version=task.state_version;
            if expected.is_some_and(|v|v!=version) {
                return Err(conflict(id));
            }
            let caps = Business(task.kind).capabilities();
            let next = match (task.status, action) {
(Queued,Pausing) if caps.supports_pause=>{
                    tx.execute("UPDATE tasks SET status='paused',state_version=state_version+1,updated_at=? WHERE task_id=? AND state_version=? AND status='queued'",params![now(),id,version])?;
                    let updated = current(tx,id)?;
                    let snap = read(tx, &updated)?;
                    return Ok((updated, snap))
                }
                (Running, Pausing) if caps.supports_pause => Pausing,
                (Paused, Queued) if caps.supports_resume => Queued,
                (Running | Pausing, Cancelling) => Cancelling,
                (Queued | Paused, Cancelling) => Cancelled,
                (Cancelled | Cancelling, Cancelling)
                | (Paused | Pausing, Pausing)
                | (Queued, Queued) => {
                    let snap = read(tx, &task)?;
                    return Ok((task, snap));
                }
                _ => return Err(conflict(id)),
            };
            if task.kind == TaskKind::Mining && matches!(next, Cancelled | Cancelling) {
                tx.execute(
                    "UPDATE jobs SET stop_reason='user_stopped' WHERE task_id=?",
                    [id],
                )?;
            }
            let updated = TaskStore::transition_task_state_in(
                tx,
                id,
                version,
                next,
                &now(),
            )?;
            let snap = read(tx, &updated)?;
            Ok((updated, snap))
        })?;
        let (task, snap) = match task.status {
            Pausing => {
                self.signal(id, ControlSignal::Pause);
                if !self.inner.active.lock().unwrap().contains_key(&id)
                    && let Ok(_guard) = self.inner.scheduler.try_lock()
                {
                    self.finish(&task, TaskOutcome::Interrupted, 0)?;
                    let updated = self.task(id)?;
                    let snap = read(&self.db_pool().read(), &updated)?;
                    (updated, snap)
                } else {
                    (task, snap)
                }
            }
            Cancelling => {
                self.signal(id, ControlSignal::Cancel);
                if !self.inner.active.lock().unwrap().contains_key(&id)
                    && let Ok(_guard) = self.inner.scheduler.try_lock()
                {
                    self.finish(&task, TaskOutcome::Interrupted, 0)?;
                    let updated = self.task(id)?;
                    let snap = read(&self.db_pool().read(), &updated)?;
                    (updated, snap)
                } else {
                    (task, snap)
                }
            }
            Queued => {
                self.wake_tasks();
                (task, snap)
            }
            _ => (task, snap),
        };
        self.inner.wake.notify_one();
        Ok((task, snap))
    }
    pub fn set_priority(
        &self,
        id: i64,
        priority: TaskPriority,
        version: i64,
    ) -> Result<TaskRecord> {
        let task=self.db_pool().write_tx(|tx|{
            if tx.execute("UPDATE tasks SET priority=?1,state_version=state_version+(priority<>?1),updated_at=?2 WHERE task_id=?3 AND state_version=?4 AND status NOT IN ('cancelled','failed','completed','cancelling')",params![priority,now(),id,version])?!=1{return Err(conflict(id))}
            current(tx,id)
        })?;
        self.inner.cluster.set_priority(id, priority);
        self.inner.wake.notify_one();
        Ok(task)
    }

    pub(super) fn recover_tasks(&self) -> Result<Vec<i64>> {
        self.db_pool().write_tx(|tx|{
            let paths=tx.prepare("SELECT j.task_id FROM jobs j JOIN tasks t USING(task_id) WHERE t.status='running'")?.query_map([],|r|r.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let stamp=now();
            tx.execute("UPDATE factor_curation_runs SET status='failed',error_message='interrupted by restart',finished_at=? WHERE status='running'",[&stamp])?;
            tx.execute("UPDATE jobs SET current_pid=NULL WHERE current_pid IS NOT NULL",[])?;
            tx.execute("UPDATE tasks SET run_epoch=run_epoch+1,state_version=state_version+1,updated_at=?1,wait_reason=NULL,wait_started_at=NULL,
               finished_at=CASE WHEN status='cancelling' THEN ?1 END,
               status=CASE status WHEN 'pausing' THEN 'paused' WHEN 'cancelling' THEN 'cancelled' ELSE 'queued' END
               WHERE status IN ('running','pausing','cancelling')",[&stamp])?;
            Ok(paths)
        })
    }
    fn claim(&self) -> Result<Option<TaskRecord>> {
        let runtime = self.inner.runtime.read().unwrap();
        self.db_pool().write_tx(|tx| {
            Ok(TaskStore::claim_next_task_in(
                tx,
                runtime.max_active_tasks,
                &now(),
            )?)
        })
    }
    pub(super) fn wake_tasks(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.inner.wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        if !self.inner.daemon.load(std::sync::atomic::Ordering::Acquire)
            && !*self.inner.seed_shutdown.borrow()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let m = self.clone();
            return Some(handle.spawn(async move {
                let _guard = m.inner.scheduler.lock().await;
                if m.inner.daemon.load(std::sync::atomic::Ordering::Acquire)
                    || *m.inner.seed_shutdown.borrow()
                {
                    return;
                }
                let listeners = m.inner.cluster.serve().await;
                match listeners {
                    Ok(mut listeners) => {
                        if let Err(e) = m.dispatch(m.inner.seed_shutdown.subscribe(), true).await {
                            tracing::error!(%e,"task dispatch failed")
                        }
                        m.inner.cluster.shutdown().await;
                        listeners.shutdown().await;
                    }
                    Err(e) => tracing::error!(%e,"worker listener failed"),
                }
            }));
        }
        None
    }
    pub(super) async fn dispatch(
        &self,
        mut shutdown: watch::Receiver<bool>,
        standalone: bool,
    ) -> Result<()> {
        let mut tasks = JoinSet::new();
        let mut segment = None;
        let result: Result<()> = 'scheduler: loop {
            while !shutting_down(&shutdown) {
                let task = match self.blocking(|m| m.claim()).await {
                    Ok(Some(task)) => task,
                    Ok(None) => break,
                    Err(e) => {
                        tracing::error!(%e,"failed to claim task");
                        tokio::select! {
                            _=shutdown_requested(&mut shutdown)=>break 'scheduler Ok(()),
                            _=sleep(Duration::from_secs(1))=>continue,
                        }
                    }
                };
                let id = task.task_id;
                let (send, rx) = watch::channel(ControlSignal::Run);
                self.inner.active.lock().unwrap().insert(id, send);
                let scoped = Self {
                    inner: self.inner.clone(),
                    store: self.store.scoped(id, task.run_epoch),
                    control: Some(rx),
                };
                let ctx = TaskContext {
                    task: task.clone(),
                    manager: scoped,
                    shutdown: shutdown.clone(),
                };
                let manager = self.clone();
                tasks.spawn(async move {
                    let start = Instant::now();
                    let outcome = tokio::spawn(async move { ctx.execute().await })
                        .await
                        .unwrap_or_else(|e| TaskOutcome::Failed(e.to_string()));
                    manager.inner.active.lock().unwrap().remove(&id);
                    let elapsed = start.elapsed().as_millis() as i64;
                    if let Err(e) = manager
                        .blocking(move |m| m.finish(&task, outcome, elapsed))
                        .await
                    {
                        tracing::error!(%e,id,"task finalization failed");
                    }
                    manager.inner.combine_changed.notify_waiters();
                    manager.inner.bt_changes.send_replace(());
                    manager.inner.autoscaler.wake.notify_one();
                });
            }
            if shutting_down(&shutdown) {
                break Ok(());
            }
            let mut deadline = None;
            if segment.is_none() && !self.inner.pending_segment_evals.lock().unwrap().is_empty() {
                let next = self
                    .factor_store()
                    .list_active_study_combine_runs()?
                    .iter()
                    .map(|r| r.id)
                    .min();
                let (ready, at) = self.ready_segment(Instant::now(), next);
                if let Some(key) = ready {
                    let m = self.clone();
                    let mut stop = shutdown.clone();
                    segment = Some(tokio::spawn(async move {
                        m.evaluate_segment(key, &mut stop).await;
                    }));
                } else {
                    deadline = at.filter(|at| *at > Instant::now());
                }
            }
            if standalone && tasks.is_empty() && segment.is_none() && deadline.is_none() {
                break Ok(());
            }
            tokio::select! {
                _=shutdown_requested(&mut shutdown)=>break Ok(()),
                _=self.inner.wake.notified()=>{},
                Some(result)=tasks.join_next()=>report_task(result),
                result=async{segment.as_mut().unwrap().await},if segment.is_some()=>{report_task(result);segment=None;},
                _=wait_deadline(deadline),if deadline.is_some()=>{},
                _=sleep(Duration::from_secs(2))=>{}
            }
        };
        self.inner.cluster.changed();
        while let Some(result) = tasks.join_next().await {
            report_task(result);
        }
        if let Some(handle) = segment {
            report_task(handle.await);
        }
        result
    }
    fn finish(&self, task: &TaskRecord, outcome: TaskOutcome, elapsed: i64) -> Result<()> {
        let id = task.task_id;
        self.inner.cluster.end_epoch(id, task.run_epoch);
        self.db_pool().write_tx(|tx| {
            let row = current(tx, id)?;
            if row.run_epoch != task.run_epoch {
                return Err(conflict(id));
            }
            tx.execute(
                "UPDATE task_stats SET total_wall_ms=total_wall_ms+? WHERE task_id=?",
                [elapsed, id],
            )?;
            let next = match row.status {
                Cancelling => Cancelled,
                Pausing => Paused,
                Running => match outcome {
                    TaskOutcome::Interrupted => return Ok(()),
                    TaskOutcome::Completed => Completed,
                    TaskOutcome::Failed(msg) => {
                        tx.execute(
                            "UPDATE tasks SET error_message=? WHERE task_id=?",
                            params![msg, id],
                        )?;
                        Failed
                    }
                },
                _ => return Ok(()),
            };
            TaskStore::transition_task_state_in(tx, id, row.state_version, next, &now())?;
            if task.kind == TaskKind::Mining {
                tx.execute(
                    "UPDATE jobs SET current_pid=NULL WHERE task_id=? AND current_pid IS NOT NULL",
                    [id],
                )?;
            }
            Ok(())
        })
    }
}
impl TaskContext {
    async fn execute(self) -> TaskOutcome {
        let id = self.task.task_id;
        let cp=self.manager.blocking(move|m|{
            let state=m.task(id)?;
            if state.status!=Running{return Err(conflict(id))}
            let db=m.db_pool().read();
            let cp=db.query_row("SELECT * FROM task_checkpoints WHERE task_id=?",[id],TaskCheckpoint::from_row).optional()?;
            if let Some(c)=&cp {
                validate_checkpoint(m.layout(),c)?;
                let cursor=checkpoint_inputs(state.kind,c)?;
                let matches_input=match state.kind {
                    TaskKind::FactorSet=>db.query_row(FACTOR_SET_INPUTS,[id],|r|r.get(0))?,
                    TaskKind::Gru=>db.query_row("SELECT json_object('segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total) FROM gru_mining_runs WHERE task_id=?",[id],|r|r.get(0))?,
                    TaskKind::Mining=>db.query_row("SELECT json_object('run',current_run_id,'rounds',total_rounds,'waves',waves_completed) FROM jobs WHERE task_id=?",[id],|r|r.get::<_,String>(0))?,
                    TaskKind::Combine=>db.query_row("SELECT json_object('segment',segment_seq,'inputs',input_factor_ids_json,'config',combine_config_json) FROM study_combine_runs WHERE task_id=?",[id],|r|r.get(0))?,
                    TaskKind::Seed=>db.query_row("SELECT json_object('segment',segment_seq,'phase',phase,'evaluated',evaluated_count,'total',candidates_total) FROM study_seed_runs WHERE task_id=?",[id],|r|r.get(0))?,
                    TaskKind::Curation=>db.query_row("SELECT checkpoint_json FROM background_tasks WHERE task_id=?",[id],|r|r.get(0))?,
                    TaskKind::FactorEval=>db.query_row("SELECT json_object('segment',segment_seq,'factor_id',factor_id,'target_kind',target_kind) FROM study_factor_eval_tasks WHERE task_id=?",[id],|r|r.get(0))?,
                    TaskKind::Backtest=>{
                        drop(db);
                        let task=m.backtest_store().get_backtest_task(id)?;
                        if cursor!=backtest_inputs(&task){
                            return Err(JobsError::Invalid("backtest inputs changed".into()));
                        }
                        return Ok(cp);
                    }
                };
                if cursor!=serde_json::from_str::<serde_json::Value>(&matches_input)?{
                    return Err(JobsError::Invalid("checkpoint does not match committed task inputs".into()))
                }
            }
            if state.kind==TaskKind::Mining && db.prepare("SELECT 1 FROM mining_requests WHERE task_id=? AND response_json IS NULL AND reconcile_status='pending'")?.exists([id])?{
                return Err(JobsError::Conflict("unconfirmed LLM request requires manual reconciliation".into()))
            }
            Ok(cp)
        }).await;
        match cp {
            Ok(checkpoint) => Business(self.task.kind).run(self, checkpoint).await,
            Err(e) => TaskOutcome::Failed(e.to_string()),
        }
    }
}

fn checkpoint_inputs(kind: TaskKind, checkpoint: &TaskCheckpoint) -> Result<serde_json::Value> {
    let mut cursor = serde_json::from_str::<serde_json::Value>(&checkpoint.cursor_json)?;
    if kind == TaskKind::FactorSet
        && let Some(inputs) = cursor.as_object_mut()
    {
        inputs.remove("orthogonal");
    }
    Ok(cursor)
}

fn validate_checkpoint(layout: &StorageLayout, c: &TaskCheckpoint) -> Result<()> {
    if c.schema_version != 1
        || c.commit_seq <= 0
        || !serde_json::from_str::<serde_json::Value>(&c.cursor_json)?.is_object()
    {
        return Err(JobsError::Invalid(
            "incompatible or corrupt task checkpoint".into(),
        ));
    }
    if let Some(raw) = c.snapshot_ref.as_deref() {
        let id = qsuite_store::normalize_manifest_id(raw).map_err(|e| {
            JobsError::Invalid(format!("invalid task checkpoint snapshot_ref {raw:?}: {e}"))
        })?;
        DataStore::new(&layout.market_dir)
            .resolve_manifest_bytes(&id)
            .map_err(|e| {
                JobsError::Invalid(format!(
                    "missing or corrupt pinned market snapshot {id}: {e}"
                ))
            })?;
    }
    let files = c
        .artifact_refs
        .as_deref()
        .map(serde_json::from_str::<Vec<String>>)
        .transpose()?
        .unwrap_or_default();
    for file in &files {
        if file.is_empty() || !layout.home_dir.join(file).exists() {
            return Err(JobsError::Invalid(format!(
                "missing task checkpoint reference {file}"
            )));
        }
    }
    Ok(())
}

pub(crate) fn initial_checkpoint_cursor_in(
    tx: &Transaction<'_>,
    task_id: i64,
    kind: TaskKind,
) -> std::result::Result<String, rusqlite::Error> {
    match kind {
        TaskKind::FactorSet => tx.query_row(FACTOR_SET_INPUTS, [task_id], |r| r.get(0)),
        TaskKind::Gru => tx.query_row(
            "SELECT json_object('segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total) FROM gru_mining_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Mining => tx.query_row(
            "SELECT json_object('run',current_run_id,'rounds',total_rounds,'waves',waves_completed) FROM jobs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Combine => tx.query_row(
            "SELECT json_object('segment',segment_seq,'inputs',input_factor_ids_json,'config',combine_config_json) FROM study_combine_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Seed => tx.query_row(
            "SELECT json_object('segment',segment_seq,'phase',phase,'evaluated',evaluated_count,'total',candidates_total) FROM study_seed_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Curation => tx.query_row(
            "SELECT checkpoint_json FROM background_tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::FactorEval => tx.query_row(
            "SELECT json_object('segment',segment_seq,'factor_id',factor_id,'target_kind',target_kind) FROM study_factor_eval_tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Backtest => tx.query_row(
            "SELECT json_object('build',b.strategy_build_id,'source_sha256',s.source_sha256,'segment',b.segment_seq,'request',json(b.request_json))
             FROM backtest_tasks b
             JOIN strategy_builds s ON s.id=b.strategy_build_id
             WHERE b.task_id=?",
            [task_id],
            |r| r.get(0),
        ),
    }
}
impl TaskManager {
    pub(super) async fn wait_control(&self, id: i64) -> Result<()> {
        let mut updates = self.inner.bt_changes.subscribe();
        while matches!(self.task(id)?.status, Cancelling | Pausing) {
            if !self.inner.active.lock().unwrap().contains_key(&id)
                && let Ok(_guard) = self.inner.scheduler.try_lock()
            {
                let row = self.task(id)?;
                self.finish(&row, TaskOutcome::Interrupted, 0)?;
                break;
            }
            if updates.changed().await.is_err() {
                break;
            }
        }
        Ok(())
    }
    pub(super) fn signal_cancelled(&self, study: i64) -> Result<()> {
        let ids = self
            .inner
            .active
            .lock()
            .unwrap()
            .keys()
            .copied()
            .collect::<Vec<_>>();
        for id in ids {
            let row = self.task(id)?;
            if row.study_id == Some(study) && matches!(row.status, Cancelled | Cancelling) {
                self.signal(id, ControlSignal::Cancel)
            }
        }
        self.inner.combine_changed.notify_waiters();
        self.inner.wake.notify_one();
        Ok(())
    }
    pub fn reconcile_mining_llm_request(
        &self,
        task_id: i64,
        expected_state_version: Option<i64>,
        action: MiningLlmReconcileAction,
    ) -> Result<TaskRecord> {
        self.reconcile_mining_llm_request_with_snapshot(
            task_id,
            expected_state_version,
            action,
            |_, _| Ok(()),
        )
        .map(|(task, _)| task)
    }
    pub fn reconcile_mining_llm_request_view(
        &self,
        task_id: i64,
        expected_state_version: Option<i64>,
        action: MiningLlmReconcileAction,
    ) -> Result<serde_json::Value> {
        self.reconcile_mining_llm_request_with_snapshot(
            task_id,
            expected_state_version,
            action,
            |tx, t| self.task_view_in(tx, t.task_id),
        )
        .map(|(_, view)| view)
    }
    fn reconcile_mining_llm_request_with_snapshot<T, F>(
        &self,
        task_id: i64,
        expected_state_version: Option<i64>,
        action: MiningLlmReconcileAction,
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnOnce(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        let (task, snap) = self.db_pool().write_tx(|tx| {
            let task = current(tx, task_id)?;
            if task.kind != TaskKind::Mining {
                return Err(JobsError::NotFound("job"));
            }
            if expected_state_version.is_some_and(|v| v != task.state_version) {
                return Err(conflict(task_id));
            }
            if !matches!(task.status, Failed | Paused) {
                return Err(conflict(task_id));
            }
            let stamp = now();
            let pending = tx.execute(
                "UPDATE mining_requests
                 SET reconcile_status = 'discarded', updated_at = ?1
                 WHERE task_id = ?2 AND response_json IS NULL AND reconcile_status = 'pending'",
                params![stamp, task_id],
            )?;
            if pending == 0 {
                return Err(JobsError::Conflict(
                    "no pending unconfirmed LLM request to reconcile".into(),
                ));
            }
            match action {
                MiningLlmReconcileAction::DiscardAndResume => {
                    if let Some(study_id) = task.study_id {
                        let study = FactorStore::resolve_study_in(tx, Some(&study_id.to_string()))?;
                        if study.status != StudyStatus::Active
                            || !study.is_phase_active(PhaseKind::FactorMining)
                        {
                            return Err(conflict(task_id));
                        }
                    }
                    tx.execute(
                        "UPDATE tasks
                         SET status = 'queued',
                             state_version = state_version + 1,
                             error_message = NULL,
                             stop_reason = NULL,
                             finished_at = NULL,
                             enqueued_at = ?1,
                             updated_at = ?1
                         WHERE task_id = ?2 AND state_version = ?3",
                        params![stamp, task_id, task.state_version],
                    )?;
                    tx.execute(
                        "UPDATE jobs
                         SET status = 'queued',
                             error_message = NULL,
                             stop_reason = NULL,
                             finished_at = NULL,
                             updated_at = ?1
                         WHERE task_id = ?2",
                        params![stamp, task_id],
                    )?;
                    tx.execute(
                        "INSERT INTO task_events(task_id, run_epoch, event_kind, from_status, to_status, created_at)
                         VALUES (?1, ?2, 'llm_reconcile_discard_and_resume', ?3, 'queued', ?4)",
                        params![task_id, task.run_epoch, task.status, stamp],
                    )?;
                }
                MiningLlmReconcileAction::Abort => {
                    tx.execute(
                        "UPDATE tasks
                         SET status = 'cancelled',
                             state_version = state_version + 1,
                             stop_reason = 'user_stopped',
                             finished_at = coalesce(finished_at, ?1),
                             updated_at = ?1
                         WHERE task_id = ?2 AND state_version = ?3",
                        params![stamp, task_id, task.state_version],
                    )?;
                    tx.execute(
                        "UPDATE jobs
                         SET status = 'cancelled',
                             stop_reason = 'user_stopped',
                             finished_at = coalesce(finished_at, ?1),
                             updated_at = ?1
                         WHERE task_id = ?2",
                        params![stamp, task_id],
                    )?;
                    tx.execute(
                        "INSERT INTO task_events(task_id, run_epoch, event_kind, from_status, to_status, created_at)
                         VALUES (?1, ?2, 'llm_reconcile_abort', ?3, 'cancelled', ?4)",
                        params![task_id, task.run_epoch, task.status, stamp],
                    )?;
                }
            }
            let updated = current(tx, task_id)?;
            let snap = read(tx, &updated)?;
            Ok((updated, snap))
        })?;
        if action == MiningLlmReconcileAction::DiscardAndResume {
            self.wake_tasks();
        }
        Ok((task, snap))
    }

    pub fn retry(&self, id: i64, op_id: &str) -> Result<TaskRecord> {
        self.retry_checked(id, op_id, None)
    }
    pub(super) fn retry_checked(
        &self,
        id: i64,
        op_id: &str,
        version: Option<i64>,
    ) -> Result<TaskRecord> {
        self.retry_checked_with_snapshot(id, op_id, version, |_, _| Ok(()))
            .map(|(task, _)| task)
    }
    pub(super) fn retry_checked_with_snapshot<T, F>(
        &self,
        id: i64,
        op_id: &str,
        version: Option<i64>,
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnOnce(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        if op_id.trim().is_empty() {
            return Err(JobsError::Invalid("op_id required".into()));
        }
        let (record, snap) = self.db_pool().write_tx(|tx|{
            if let Some(existing)=tx.query_row("SELECT task_id FROM task_retries WHERE source_task_id=? AND op_id=?",params![id,op_id],|r|r.get(0)).optional()?{
                let record = current(tx,existing)?;
                let snap = read(tx, &record)?;
                return Ok((record, snap));
            }
            let old=current(tx,id)?;
if version.is_some_and(|v|v!=old.state_version){return Err(conflict(id))}
            if !matches!(old.status,Cancelled|Completed|Failed){return Err(conflict(id))}
            if old.kind==TaskKind::FactorSet && (!matches!(old.status,Cancelled|Failed)||old.study_id.is_none()){return Err(conflict(id))}
            if old.kind==TaskKind::Gru && old.study_id.is_none(){return Err(conflict(id))}
            let stamp=now();
            let new=TaskStore::create_task_in(tx,old.kind,&old.title,old.study_id,old.priority,Some(id),&stamp)?;
            if let Some(study)=old.study_id{
                let study=FactorStore::resolve_study_in(tx,Some(&study.to_string()))?;
                if study.status!=StudyStatus::Active{return Err(conflict(id))}
                if old.kind==TaskKind::FactorSet && !qsuite_factor_store::is_editable_study(&study){return Err(conflict(id))}
                if matches!(old.kind, TaskKind::Gru | TaskKind::Mining) && !study.is_phase_active(PhaseKind::FactorMining){return Err(conflict(id))}
                if old.kind==TaskKind::Combine && !study.is_phase_active(PhaseKind::FactorCombine){return Err(conflict(id))}
                let table = match old.kind {
                    TaskKind::Gru => Some("gru_mining_runs"),
                    TaskKind::FactorSet => Some("study_factor_set_tasks"),
                    TaskKind::Seed => Some("study_seed_runs"),
                    TaskKind::Combine => Some("study_combine_runs"),
                    TaskKind::Backtest => Some("backtest_tasks"),
                    TaskKind::FactorEval => Some("study_factor_eval_tasks"),
                    _ => None,
                };
                if let Some(table)=table && !tx.prepare(&format!("SELECT 1 FROM {table} WHERE task_id=? AND segment_seq=?"))?.exists(params![id,study.current_segment_seq])?{return Err(conflict(id))}
            }
            let sql=match old.kind{
                TaskKind::Gru=>{
                    tx.execute("UPDATE tasks SET progress_unit='试验' WHERE task_id=?",[new])?;
                    Some("INSERT INTO gru_mining_runs(task_id,study_id,segment_seq,config_hash,config_toml,status,trials_total,started_at,updated_at)
                          SELECT ?1,study_id,segment_seq,config_hash,config_toml,'queued',trials_total,?2,?2 FROM gru_mining_runs WHERE task_id=?3")
                }
                TaskKind::FactorSet=>{
                    if tx.execute("INSERT INTO study_factor_set_tasks(task_id,study_id,set_id,segment_seq)
                        SELECT ?1,fst.study_id,fst.set_id,fst.segment_seq FROM study_factor_set_tasks fst
                        JOIN study_factor_sets s ON s.id=fst.set_id AND s.study_id=fst.study_id
                        WHERE fst.task_id=?2 AND fst.study_id=?3 AND
                        fst.task_id=(SELECT max(f.task_id) FROM study_factor_set_tasks f WHERE f.set_id=fst.set_id)",
                        params![new,id,old.study_id])?!=1{return Err(conflict(id))}
                    tx.execute(
                        "INSERT INTO study_factor_set_inputs(task_id, seq, factor_id)
                         SELECT ?1, seq, factor_id FROM study_factor_set_inputs WHERE task_id=?2",
                        params![new, id],
                    )?;
                    tx.execute("UPDATE tasks SET stage='排队等待执行',progress_total=?,progress_unit='因子' WHERE task_id=?",params![old.progress_total,new])?;
                    None
                }
                TaskKind::Mining=>{
                    tx.execute("INSERT INTO jobs(task_id,title,pricing_model,currency,max_cost_per_factor,window_secs,max_total_cost,max_total_output_tokens,created_at,updated_at,model_id,reasoning_effort,study_id,config_toml)
                    SELECT ?1,title,pricing_model,currency,max_cost_per_factor,window_secs,max_total_cost,max_total_output_tokens,?2,?2,model_id,reasoning_effort,study_id,config_toml FROM jobs WHERE task_id=?3",params![new,stamp,id])?;
                    None
                }
                TaskKind::Curation=>{
                    if tx.prepare("SELECT 1 FROM background_tasks WHERE status IN ('queued','running','pausing','paused','cancelling') UNION ALL SELECT 1 FROM factor_curation_runs WHERE status='running'")?.exists([])?{return Err(conflict(id))}
                    Some("INSERT INTO background_tasks(task_id,kind,title,status,stage,params_json,summary_json,created_at,updated_at)
                          SELECT ?1,kind,title,'queued','排队等待执行',params_json,json_object('mode',json_extract(summary_json,'$.mode'),'kept_count',0,'dup_count',0,'low_quality_count',0,'detail',json('{}')),?2,?2 FROM background_tasks WHERE task_id=?3")
                }
                TaskKind::Seed=>Some("INSERT INTO study_seed_runs(task_id,study_id,segment_seq,status,options_json,created_at,updated_at)
                    SELECT ?1,study_id,segment_seq,'queued',options_json,?2,?2 FROM study_seed_runs WHERE task_id=?3"),
                TaskKind::Combine=>{
                    let orig_name = FactorStore::prepare_combine_retry_in(tx, id)?;
                    let resolved_name=match orig_name.as_deref(){
                        Some(name)=>Some(resolve_retry_name(tx,name,|db,candidate|{
                            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM factors WHERE name=?1) OR EXISTS(SELECT 1 FROM study_combine_runs WHERE target_name=?1 AND status IN ('queued','running'))",[candidate],|r|r.get(0))?)
                        })?),
                        None=>None,
                    };
                    if let (Some(orig),Some(next))=(orig_name.as_deref(),resolved_name.as_deref()) && orig!=next {
                        tx.execute("UPDATE tasks SET title=?1 WHERE task_id=?2",params![old.title.replace(orig,next),new])?;
                    }
                    if tx.execute("INSERT INTO study_combine_runs(task_id,study_id,segment_seq,status,target_name,description,base_factor_id,input_factor_ids_json,combine_config_json,created_at,updated_at,factor_set_id)
                        SELECT ?1,study_id,segment_seq,'queued',?4,description,base_factor_id,input_factor_ids_json,combine_config_json,?2,?2,factor_set_id FROM study_combine_runs WHERE task_id=?3",params![new,stamp,id,resolved_name])?!=1{return Err(conflict(id))}
                    None
                }
                TaskKind::Backtest=>{
                    let orig_name:Option<String>=tx.query_row("SELECT name FROM backtest_tasks WHERE task_id=?",[id],|r|r.get(0)).optional()?.flatten();
                    let resolved_name=match orig_name.as_deref(){
                        Some(name)=>Some(resolve_retry_name(tx,name,|db,candidate|{
                            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM backtest_runs WHERE name=?1) OR EXISTS(SELECT 1 FROM backtest_tasks WHERE name=?1 AND status IN ('queued','running'))",[candidate],|r|r.get(0))?)
                        })?),
                        None=>None,
                    };
                    if let (Some(orig),Some(next))=(orig_name.as_deref(),resolved_name.as_deref()) && orig!=next {
                        tx.execute("UPDATE tasks SET title=?1 WHERE task_id=?2",params![old.title.replace(orig,next),new])?;
                    }
                    if tx.execute("INSERT INTO backtest_tasks(task_id,study_id,segment_seq,name,strategy_id,strategy_build_id,status,request_json,created_at,updated_at)
                        SELECT ?1,study_id,segment_seq,?4,strategy_id,strategy_build_id,'queued',request_json,?2,?2 FROM backtest_tasks WHERE task_id=?3",params![new,stamp,id,resolved_name])?!=1{return Err(conflict(id))}
                    None
                }
                TaskKind::FactorEval=>Some("INSERT INTO study_factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
                    SELECT ?1,study_id,segment_seq,factor_id,target_kind,request_json,?2,?2 FROM study_factor_eval_tasks WHERE task_id=?3"),
            };
            if let Some(sql)=sql && tx.execute(sql,params![new,stamp,id])?!=1{return Err(conflict(id))}
            if old.kind==TaskKind::Mining && !tx.prepare("SELECT 1 FROM jobs WHERE task_id=?")?.exists([new])?{return Err(conflict(id))}
            tx.execute("INSERT INTO task_retries(source_task_id,op_id,task_id) VALUES(?,?,?)",params![id,op_id,new])?;
            let record = current(tx,new)?;
            let snap = read(tx, &record)?;
            Ok((record, snap))
        })?;
        self.inner.wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        Ok((record, snap))
    }
}

fn strip_retry_suffix(name: &str) -> &str {
    if let Some((base, suffix)) = name.rsplit_once("_retry_")
        && !base.is_empty()
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        return base;
    }
    name
}

fn resolve_retry_name(
    tx: &Transaction<'_>,
    original: &str,
    mut taken: impl FnMut(&Transaction<'_>, &str) -> Result<bool>,
) -> Result<String> {
    if !taken(tx, original)? {
        return Ok(original.to_owned());
    }
    let base = strip_retry_suffix(original);
    for seq in 2.. {
        let candidate = format!("{base}_retry_{seq}");
        if !taken(tx, &candidate)? {
            return Ok(candidate);
        }
    }
    unreachable!()
}

fn backtest_inputs(task: &qsuite_backtest_store::BacktestTaskRecord) -> serde_json::Value {
    serde_json::json!({"build":task.strategy_build_id,"source_sha256":task.build_source_sha256,"segment":task.segment_seq,"request":task.request})
}
