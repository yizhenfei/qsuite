use super::*;
use crate::cluster::market_lock::{self, MarketGate};
use TaskStatus::*;
use qsuite_storage::{
    StorageError,
    tasks::{TaskCheckpoint, TaskKind, TaskPriority, TaskRecord, TaskStatus, TaskStore},
};
use qsuite_worker_proto::observe;
use rusqlite::{OptionalExtension, Transaction, params};

#[cfg(test)]
mod factor_set_wall_tests;

fn observed_task(task: &TaskRecord) -> Option<observe::Scope> {
    (matches!(
        task.kind,
        TaskKind::FactorEval
            | TaskKind::Backtest
            | TaskKind::FactorSet
            | TaskKind::Gru
            | TaskKind::Combine
            | TaskKind::SegmentEval
    ) && observe::enabled())
    .then(|| observe::Scope::task(task.task_id, task.run_epoch))
}

// Task IDs become available only after the submission transaction. Never
// invent a run epoch for a queued task. Recovered tasks may have no submit.
pub(super) fn submitted(
    start: Option<u64>,
    entered: Option<u64>,
    tx: Option<u64>,
    ids: impl IntoIterator<Item = i64>,
) {
    if let Some(commit) = observe::now() {
        for task_id in ids {
            observe::event("submit", || {
                serde_json::json!({
                    "task_id": task_id, "start_us": start, "blocking_enter_us": entered,
                    "tx_start_us": tx, "commit_us": commit,
                })
            });
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    pub supports_retry: bool,
}
#[derive(Debug)]
pub enum TaskOutcome {
    Completed,
    /// The CAS object is durable. Publish its reference only if this epoch wins.
    FactorCne5(Box<qsuite_factor_service::Cne5Archive>),
    Failed(String),
    Interrupted,
}
pub trait TaskExecutor: Send + Sync {
    fn kind(&self) -> TaskKind;
    fn capabilities(&self) -> TaskCapabilities;
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()>;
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
    pub(super) started: std::time::Instant,
}
fn now() -> String {
    timestamp(Utc::now())
}
fn conflict(id: i64) -> JobsError {
    StorageError::TaskConflict(id).into()
}
pub(super) fn current(tx: &Transaction<'_>, id: i64) -> Result<TaskRecord> {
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
    pub async fn update_stage_async(
        &self,
        stage: &'static str,
        progress_unit: &'static str,
    ) -> Result<()> {
        let ctx = self.clone();
        self.manager
            .blocking(move |_| ctx.update_stage(stage, progress_unit))
            .await
    }
    pub async fn set_stage_unit_async(
        &self,
        stage: &'static str,
        progress_unit: &'static str,
    ) -> Result<()> {
        let ctx = self.clone();
        self.manager
            .blocking(move |_| {
                ctx.display(
                    "stage=?1,progress_unit=?2",
                    params![stage, progress_unit, now(), ctx.task.task_id],
                )
            })
            .await
    }
    pub fn set_wait_reason(&self, reason: Option<qsuite_storage::tasks::WaitReason>) -> Result<()> {
        let ts = now();
        let reason_str = reason.map(qsuite_storage::tasks::WaitReason::as_str);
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
                    reason_str,
                    reason_str.map(|_| ts.as_str()),
                    ts,
                    self.task.task_id,
                    self.task.run_epoch
                ],
            )?;
            Ok(())
        })
    }
    pub async fn set_wait_reason_async(
        &self,
        reason: Option<qsuite_storage::tasks::WaitReason>,
    ) -> Result<()> {
        let ctx = self.clone();
        self.manager
            .blocking(move |_| ctx.set_wait_reason(reason))
            .await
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
    pub async fn commit_step_async(&self, checkpoint: TaskCheckpoint) -> Result<bool> {
        let ctx = self.clone();
        self.manager
            .blocking(move |_| ctx.commit_step(&checkpoint, |_| Ok(())))
            .await
    }
}

const FACTOR_SET_INPUTS:&str="SELECT json_object('set_id',fst.set_id,'segment',fst.segment_seq,'spec',s.spec_json)
    FROM study_factor_set_tasks fst JOIN study_factor_sets s ON s.id=fst.set_id WHERE fst.task_id=?";
// Recovery and claiming both advance the execution epoch. Keep only the
// latest record for each unfinished chunk. Paused time does not accrue.
fn resume_resource_waits(tx: &Transaction<'_>, id: i64, epoch: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM task_resource_waits AS w WHERE task_id=?1 AND run_epoch < (
            SELECT MAX(run_epoch) FROM task_resource_waits
            WHERE task_id=?1 AND chunk_key=w.chunk_key
        )",
        [id],
    )?;
    tx.execute(
        "UPDATE task_resource_waits SET run_epoch=?2 WHERE task_id=?1 AND run_epoch<?2",
        params![id, epoch],
    )?;
    Ok(())
}
struct MiningExecutor;
struct CurationExecutor;
struct SeedExecutor;
struct ArenaImportExecutor;
struct CombineExecutor;
struct GruExecutor;
struct GpExecutor;
struct FactorSetExecutor;
struct FactorEvalExecutor;
struct BacktestExecutor;
struct SegmentEvalExecutor;

fn initial_stage(kind: TaskKind) -> (&'static str, &'static str) {
    match kind {
        TaskKind::Mining => ("生成候选", "轮"),
        TaskKind::FactorSet => ("准备指纹", "因子"),
        TaskKind::Gru => ("训练与评测", "试验"),
        TaskKind::Gp => ("初始化种群", "代"),
        TaskKind::Seed => ("扫描候选", "因子"),
        TaskKind::ArenaImport => ("扫描候选", "因子"),
        TaskKind::Curation => ("准备范围", "因子"),
        TaskKind::Combine => ("样本准备", "折"),
        TaskKind::Backtest => ("准备数据", "交易日"),
        TaskKind::FactorEval => ("单因子评测", "因子"),
        TaskKind::SegmentEval => ("样本段补评", "模型"),
    }
}

fn validate_json_cursor(kind: TaskKind, cp: &TaskCheckpoint, expected_json: &str) -> Result<()> {
    let cursor = checkpoint_inputs(kind, cp)?;
    if cursor != serde_json::from_str::<serde_json::Value>(expected_json)? {
        return Err(JobsError::Invalid(
            "checkpoint does not match committed task inputs".into(),
        ));
    }
    Ok(())
}

fn validate_task_checkpoint(
    kind: TaskKind,
    db: &rusqlite::Connection,
    manager: &TaskManager,
    task_id: i64,
    cp: &TaskCheckpoint,
) -> Result<()> {
    validate_checkpoint(manager.layout(), kind, cp)?;
    match kind {
        TaskKind::Mining => MiningExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Curation => CurationExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Seed => SeedExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::ArenaImport => ArenaImportExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Combine => CombineExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Gru => GruExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Gp => GpExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::FactorSet => FactorSetExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::FactorEval => FactorEvalExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::Backtest => BacktestExecutor.validate_checkpoint(db, manager, task_id, cp),
        TaskKind::SegmentEval => SegmentEvalExecutor.validate_checkpoint(db, manager, task_id, cp),
    }
}

fn capabilities_for(kind: TaskKind) -> TaskCapabilities {
    match kind {
        TaskKind::Curation => CurationExecutor.capabilities(),
        TaskKind::Mining => MiningExecutor.capabilities(),
        TaskKind::Seed => SeedExecutor.capabilities(),
        TaskKind::ArenaImport => ArenaImportExecutor.capabilities(),
        TaskKind::Combine => CombineExecutor.capabilities(),
        TaskKind::Gru => GruExecutor.capabilities(),
        TaskKind::Gp => GpExecutor.capabilities(),
        TaskKind::FactorSet => FactorSetExecutor.capabilities(),
        TaskKind::FactorEval => FactorEvalExecutor.capabilities(),
        TaskKind::Backtest => BacktestExecutor.capabilities(),
        TaskKind::SegmentEval => SegmentEvalExecutor.capabilities(),
    }
}

async fn run_executor(ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
    match ctx.task.kind {
        TaskKind::Mining => MiningExecutor.run(ctx, checkpoint).await,
        TaskKind::Curation => CurationExecutor.run(ctx, checkpoint).await,
        TaskKind::Seed => SeedExecutor.run(ctx, checkpoint).await,
        TaskKind::ArenaImport => ArenaImportExecutor.run(ctx, checkpoint).await,
        TaskKind::Combine => CombineExecutor.run(ctx, checkpoint).await,
        TaskKind::Gru => GruExecutor.run(ctx, checkpoint).await,
        TaskKind::Gp => GpExecutor.run(ctx, checkpoint).await,
        TaskKind::FactorSet => FactorSetExecutor.run(ctx, checkpoint).await,
        TaskKind::FactorEval => FactorEvalExecutor.run(ctx, checkpoint).await,
        TaskKind::Backtest => BacktestExecutor.run(ctx, checkpoint).await,
        TaskKind::SegmentEval => SegmentEvalExecutor.run(ctx, checkpoint).await,
    }
}

fn outcome_from(ctx: &TaskContext, result: Result<()>) -> TaskOutcome {
    match result {
        Err(e) => TaskOutcome::Failed(e.to_string()),
        Ok(()) if shutting_down(&ctx.shutdown) => TaskOutcome::Interrupted,
        Ok(()) => TaskOutcome::Completed,
    }
}

impl TaskExecutor for MiningExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Mining
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT json_object('run',current_run_id,'rounds',total_rounds,'waves',waves_completed) FROM jobs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let res = async {
            if checkpoint.is_none() {
                let (stage, unit) = initial_stage(self.kind());
                ctx.update_stage_async(stage, unit).await?;
            }
            let job = ctx.manager.execution_state(ctx.task.task_id).await?;
            ctx.manager
                .run_job_inner(job, ctx.shutdown.clone(), &ctx)
                .await
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for CurationExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Curation
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: true,
            supports_resume: true,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT coalesce((SELECT cursor_json FROM task_checkpoints WHERE task_id=?1),'{}')",
            [task_id],
            |r| r.get(0),
        )?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let res = async {
            if checkpoint.is_none() {
                let (stage, unit) = initial_stage(self.kind());
                ctx.update_stage_async(stage, unit).await?;
            }
            let mut shutdown = ctx.shutdown.clone();
            ctx.manager
                .run_background(ctx.task.task_id, checkpoint, &mut shutdown)
                .await
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for SeedExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Seed
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        Ok(FactorService::validate_seed_checkpoint_in(db, task_id, cp)?)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            if checkpoint.is_none() {
                let (stage, unit) = initial_stage(self.kind());
                ctx.update_stage_async(stage, unit).await?;
            }
            let mut resume = ctx.task.run_epoch > 1;
            let mut stop = ctx.control_signal();
            loop {
                if shutting_down(&shutdown) || *stop.borrow() != ControlSignal::Run {
                    break;
                }
                let mut retry = manager.inner.retry_signal.subscribe();
                let Some(delay) = manager.seed_attempt(id, resume, &shutdown).await? else {
                    break;
                };
                resume = true;
                ctx.set_wait_reason_async(Some(qsuite_storage::tasks::WaitReason::Backoff))
                    .await?;
                let interrupted = tokio::select! {
                    _ = sleep(delay) => false,
                    _ = stop.wait_for(|s| *s != ControlSignal::Run) => true,
                    _ = shutdown_requested(&mut shutdown) => true,
                    _ = wait_retry(id, &mut retry) => false,
                };
                ctx.set_wait_reason_async(None).await?;
                if interrupted {
                    break;
                }
            }
            Ok::<_, JobsError>(())
        }
        .await;
        outcome_from(&ctx, res)
    }
}
impl TaskExecutor for ArenaImportExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::ArenaImport
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: false,
        }
    }
    fn validate_checkpoint(
        &self,
        _db: &rusqlite::Connection,
        _manager: &TaskManager,
        _task_id: i64,
        _cp: &TaskCheckpoint,
    ) -> Result<()> {
        Ok(())
    }
    async fn run(&self, ctx: TaskContext, _checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let shutdown = ctx.shutdown.clone();
        let res = manager.arena_import_attempt(id, &shutdown).await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for CombineExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Combine
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT json_object('segment',segment_seq,'inputs',input_factor_ids_json,'config',combine_config_json) FROM study_combine_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            if checkpoint.is_none() {
                let (stage, unit) = initial_stage(self.kind());
                ctx.update_stage_async(stage, unit).await?;
            }
            let mut stop = ctx.control_signal();
            loop {
                if shutting_down(&shutdown) || *stop.borrow() != ControlSignal::Run {
                    break;
                }
                let mut retry = manager.inner.retry_signal.subscribe();
                let run = manager
                    .blocking(move |m| Ok(m.factor_service().get_study_combine_run(id)?.run))
                    .await?;
                let Some(delay) = manager.combine_attempt(run, &mut shutdown).await? else {
                    break;
                };
                ctx.set_wait_reason_async(Some(qsuite_storage::tasks::WaitReason::Backoff))
                    .await?;
                let interrupted = tokio::select! {
                    _ = sleep(delay) => false,
                    _ = stop.wait_for(|s| *s != ControlSignal::Run) => true,
                    _ = shutdown_requested(&mut shutdown) => true,
                    _ = wait_retry(id, &mut retry) => false,
                };
                ctx.set_wait_reason_async(None).await?;
                if interrupted {
                    break;
                }
            }
            Ok::<_, JobsError>(())
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for GpExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Gp
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: true,
            supports_resume: true,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        super::gp::validate_gp_checkpoint(db, task_id, cp)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let mut shutdown = ctx.shutdown.clone();
        match ctx
            .manager
            .run_gp(ctx.task.task_id, &ctx, checkpoint, &mut shutdown)
            .await
        {
            Ok(qsuite_research::gp::GpRunOutcome::Completed) => TaskOutcome::Completed,
            Ok(
                qsuite_research::gp::GpRunOutcome::Paused
                | qsuite_research::gp::GpRunOutcome::Cancelled,
            ) => TaskOutcome::Interrupted,
            Err(e) => TaskOutcome::Failed(e.to_string()),
        }
    }
}

impl TaskExecutor for GruExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Gru
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT json_object('mining_arena_id',mining_arena_id,'segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total) FROM gru_mining_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )?;
        let mut cursor = checkpoint_inputs(self.kind(), cp)?;
        let expected_val = serde_json::from_str::<serde_json::Value>(&expected)?;
        if let Some(obj) = cursor.as_object_mut() {
            if !obj.contains_key("mining_arena_id")
                && let Some(legacy) = obj.remove("mining_range_id")
            {
                obj.insert("mining_arena_id".into(), legacy);
            }
            if !obj.contains_key("mining_arena_id")
                && expected_val
                    .get("mining_arena_id")
                    .is_some_and(serde_json::Value::is_null)
            {
                obj.insert("mining_arena_id".into(), serde_json::Value::Null);
            }
        }
        if cursor != expected_val {
            return Err(JobsError::Invalid(
                "checkpoint does not match committed task inputs".into(),
            ));
        }
        Ok(())
    }
    async fn run(&self, ctx: TaskContext, _checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            let (stage, unit) = initial_stage(self.kind());
            ctx.set_stage_unit_async(stage, unit).await?;
            ctx.manager
                .run_gru(ctx.task.task_id, &ctx, &mut shutdown)
                .await
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for FactorSetExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::FactorSet
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(FACTOR_SET_INPUTS, [task_id], |r| r.get(0))?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            // Verify old publications before creating any missing checkpoint.
            let epoch = ctx.task.run_epoch;
            let started = ctx.started;
            if (epoch > 1 || ctx.task.source_task_id.is_some())
                && manager
                    .blocking(move |m| {
                        Ok(m.factor_service()
                            .with_factor_set_clock(id, epoch, started)
                            .finish_saved_static_factor_set(id, epoch)?)
                    })
                    .await?
            {
                return Ok(());
            }
            if checkpoint.is_none() {
                let (stage, unit) = if ctx.task.progress_unit.as_deref() == Some("切片") {
                    (qsuite_factor_service::ROLLING_STAGE, "切片")
                } else {
                    initial_stage(self.kind())
                };
                ctx.update_stage_async(stage, unit).await?;
                let cursor_json = manager
                    .blocking(move |m| {
                        Ok(m.db_pool()
                            .read()
                            .query_row(FACTOR_SET_INPUTS, [id], |r| r.get(0))?)
                    })
                    .await?;
                if !ctx
                    .commit_step_async(TaskCheckpoint {
                        task_id: id,
                        commit_seq: 1,
                        schema_version: 1,
                        snapshot_ref: None,
                        artifact_refs: None,
                        cursor_json,
                        updated_at: now(),
                    })
                    .await?
                {
                    return Err(conflict(id));
                }
            }
            let mut failures = 0;
            let mut stop = ctx.control_signal();
            loop {
                if shutting_down(&shutdown) || *stop.borrow() != ControlSignal::Run {
                    break;
                }
                let mut retry = manager.inner.retry_signal.subscribe();
                let Some(delay) = manager
                    .factor_set_attempt(id, &ctx, &mut shutdown, failures)
                    .await?
                else {
                    break;
                };
                failures += 1;
                ctx.set_wait_reason_async(Some(qsuite_storage::tasks::WaitReason::Backoff))
                    .await?;
                let interrupted = tokio::select! {
                    _ = sleep(delay) => false,
                    _ = stop.wait_for(|s| *s != ControlSignal::Run) => true,
                    _ = shutdown_requested(&mut shutdown) => true,
                    _ = wait_retry(id, &mut retry) => false,
                };
                ctx.set_wait_reason_async(None).await?;
                if interrupted {
                    break;
                }
            }
            Ok::<_, JobsError>(())
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for FactorEvalExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::FactorEval
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT json_object('segment',segment_seq,'factor_id',factor_id,'target_kind',target_kind) FROM factor_eval_tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            if checkpoint.is_none() {
                let (stage, unit) = initial_stage(self.kind());
                ctx.update_stage_async(stage, unit).await?;
            }
            ctx.manager
                .run_factor_eval(ctx.task.task_id, &ctx, &mut shutdown)
                .await
        }
        .await;
        match res {
            Ok(_) if shutting_down(&ctx.shutdown) => TaskOutcome::Interrupted,
            Ok(outcome) => outcome,
            Err(error) => TaskOutcome::Failed(error.to_string()),
        }
    }
}

impl TaskExecutor for BacktestExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::Backtest
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        _db: &rusqlite::Connection,
        manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let cursor = checkpoint_inputs(self.kind(), cp)?;
        let task = manager.backtest_store().get_backtest_task(task_id)?;
        if cursor != backtest_inputs(&task) {
            return Err(JobsError::Invalid("backtest inputs changed".into()));
        }
        Ok(())
    }
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            let (stage, unit) = initial_stage(self.kind());
            ctx.update_stage_async(stage, unit).await?;
            let task = ctx
                .manager
                .blocking(move |m| Ok(m.backtest_store().get_backtest_task(id)?))
                .await?;
            let inputs = backtest_inputs(&task);
            if let Some(cp) = checkpoint {
                if serde_json::from_str::<serde_json::Value>(&cp.cursor_json)? != inputs {
                    return Err(JobsError::Invalid("backtest inputs changed".into()));
                }
            } else {
                ctx.commit_step_async(TaskCheckpoint {
                    task_id: id,
                    commit_seq: 1,
                    schema_version: 1,
                    snapshot_ref: None,
                    artifact_refs: None,
                    cursor_json: inputs.to_string(),
                    updated_at: now(),
                })
                .await?;
            }
            ctx.manager
                .run_backtest(id, ctx.task.run_epoch, &mut shutdown)
                .await
        }
        .await;
        outcome_from(&ctx, res)
    }
}

impl TaskExecutor for SegmentEvalExecutor {
    fn kind(&self) -> TaskKind {
        TaskKind::SegmentEval
    }
    fn capabilities(&self) -> TaskCapabilities {
        TaskCapabilities {
            supports_pause: false,
            supports_resume: false,
            supports_retry: true,
        }
    }
    fn validate_checkpoint(
        &self,
        db: &rusqlite::Connection,
        _manager: &TaskManager,
        task_id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let expected: String = db.query_row(
            "SELECT json_object('study_id',study_id,'segment_seq',segment_seq,'factor_ids',json(factor_ids_json)) FROM study_segment_eval_tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )?;
        validate_json_cursor(self.kind(), cp, &expected)
    }
    async fn run(&self, ctx: TaskContext, _checkpoint: Option<TaskCheckpoint>) -> TaskOutcome {
        let manager = &ctx.manager;
        let id = ctx.task.task_id;
        let mut shutdown = ctx.shutdown.clone();
        let res = async {
            let (stage, unit) = initial_stage(self.kind());
            ctx.set_stage_unit_async(stage, unit).await?;
            let mut failures = 0;
            let mut stop = ctx.control_signal();
            loop {
                if shutting_down(&shutdown) || *stop.borrow() != ControlSignal::Run {
                    break;
                }
                let mut retry = manager.inner.retry_signal.subscribe();
                let Some(delay) = manager
                    .segment_eval_attempt(id, &ctx, &mut shutdown, failures)
                    .await?
                else {
                    break;
                };
                failures += 1;
                ctx.set_wait_reason_async(Some(qsuite_storage::tasks::WaitReason::Backoff))
                    .await?;
                let interrupted = tokio::select! {
                    _ = sleep(delay) => false,
                    _ = stop.wait_for(|s| *s != ControlSignal::Run) => true,
                    _ = shutdown_requested(&mut shutdown) => true,
                    _ = wait_retry(id, &mut retry) => false,
                };
                ctx.set_wait_reason_async(None).await?;
                if interrupted {
                    break;
                }
            }
            Ok::<_, JobsError>(())
        }
        .await;
        outcome_from(&ctx, res)
    }
}

struct ClaimedTask {
    task: TaskRecord,
    send: watch::Sender<ControlSignal>,
    rx: watch::Receiver<ControlSignal>,
}

pub(super) fn is_research_owned_auto_approved_mining_task_in(
    conn: &rusqlite::Connection,
    actor: &crate::TaskActor,
    task_id: i64,
    kind: TaskKind,
    submitted_by: Option<&str>,
) -> Result<bool> {
    if kind != TaskKind::Mining {
        return Ok(false);
    }
    let crate::TaskActor::Research { principal_id } = actor else {
        return Ok(false);
    };
    if submitted_by != Some(principal_id.as_str()) {
        return Ok(false);
    }
    let allowed: bool = conn.query_row(
        "SELECT EXISTS(
             SELECT 1
             FROM jobs j
             JOIN llm_models m ON m.id = j.model_id
             JOIN llm_providers p ON p.id = m.provider_id
             WHERE j.task_id = ?1
               AND p.requires_approval = 0
               AND EXISTS (
                   SELECT 1
                   FROM llm_mining_proposals lp
                   WHERE lp.job_id = j.task_id
                     AND lp.submitted_by = ?2
               )
         )",
        params![task_id, principal_id],
        |row| row.get(0),
    )?;
    Ok(allowed)
}

impl TaskManager {
    // Read the baseline before execution. A later finish can then reconcile
    // the same invocation against the exact total even if publication already
    // persisted most of it. A stale claim must never inherit a newer baseline.
    fn claimed_status(&self, id: i64, epoch: i64) -> Result<(TaskStatus, Option<i64>)> {
        Ok(self.db_pool().read().query_row(
            "SELECT status, CASE WHEN kind='factor_set' AND run_epoch=?2 THEN
                (SELECT total_wall_ms FROM task_stats WHERE task_id=?1 AND last_run_epoch=?2)
             END FROM tasks WHERE task_id=?1",
            [id, epoch],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    }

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
    pub fn cancel_for_actor(
        &self,
        actor: &crate::TaskActor,
        id: i64,
        expected: Option<i64>,
        expected_kind: Option<TaskKind>,
        expected_study: Option<i64>,
    ) -> Result<TaskRecord> {
        self.cancel_for_actor_with_snapshot(
            actor,
            id,
            expected,
            expected_kind,
            expected_study,
            |_, _| Ok(()),
        )
        .map(|(task, _)| task)
    }
    pub(super) fn cancel_resolved_for_actor<R>(
        &self,
        actor: &crate::TaskActor,
        expected: Option<i64>,
        expected_kind: Option<TaskKind>,
        resolve: R,
    ) -> Result<TaskRecord>
    where
        R: FnOnce(&rusqlite::Connection) -> Result<(i64, Option<i64>)>,
    {
        self.change_resolved_with_snapshot(
            resolve,
            expected,
            Cancelling,
            |tx, task, expected_study| {
                let auto_mining = is_research_owned_auto_approved_mining_task_in(
                    tx,
                    actor,
                    task.task_id,
                    task.kind,
                    task.submitted_by.as_deref(),
                )?;
                if expected_kind.is_some_and(|k| task.kind != k)
                    || expected_study.is_some_and(|s| task.study_id != Some(s))
                    || (!actor.can_read_task_kind(task.kind) && !auto_mining)
                {
                    return Err(JobsError::NotFound("task"));
                }
                if !actor.can_cancel_task(task.kind, task.submitted_by.as_deref()) && !auto_mining {
                    return Err(JobsError::Forbidden(
                        "not authorized to cancel this task".into(),
                    ));
                }
                Ok(())
            },
            |_, _| Ok(()),
        )
        .map(|(task, _)| task)
    }
    pub(super) fn cancel_for_actor_with_snapshot<T, F>(
        &self,
        actor: &crate::TaskActor,
        id: i64,
        expected: Option<i64>,
        expected_kind: Option<TaskKind>,
        expected_study: Option<i64>,
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        self.change_checked_with_snapshot(
            id,
            expected,
            Cancelling,
            |tx, task| {
                let auto_mining = is_research_owned_auto_approved_mining_task_in(
                    tx,
                    actor,
                    task.task_id,
                    task.kind,
                    task.submitted_by.as_deref(),
                )?;
                if expected_kind.is_some_and(|k| task.kind != k)
                    || expected_study.is_some_and(|s| task.study_id != Some(s))
                    || (!actor.can_read_task_kind(task.kind) && !auto_mining)
                {
                    return Err(JobsError::NotFound("task"));
                }
                if !actor.can_cancel_task(task.kind, task.submitted_by.as_deref()) && !auto_mining {
                    return Err(JobsError::Forbidden(
                        "not authorized to cancel this task".into(),
                    ));
                }
                Ok(())
            },
            read,
        )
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
        self.inner.cluster.changed();
    }
    pub(super) fn signal_cancel_and_finalize_inactive(&self, task: &TaskRecord) -> Result<bool> {
        if task.status != Cancelling {
            return Ok(false);
        }
        let latest = self.task(task.task_id)?;
        if latest.run_epoch != task.run_epoch {
            return Err(conflict(task.task_id));
        }
        if latest.status != Cancelling {
            return Ok(latest.status == Cancelled);
        }
        self.signal(task.task_id, ControlSignal::Cancel);
        let inactive = {
            let _claim_guard = self.inner.claim_guard.lock().unwrap();
            !self
                .inner
                .active
                .lock()
                .unwrap()
                .contains_key(&task.task_id)
        };
        if inactive {
            self.finish(task, TaskOutcome::Interrupted, 0)?;
            self.inner.bt_changes.send_replace(());
            self.inner.wake.notify_one();
            self.inner.autoscaler.wake.notify_one();
            return Ok(true);
        }
        Ok(false)
    }
    pub(super) fn cancel_current(&self, id: i64) -> Result<TaskRecord> {
        self.change(id, None, Cancelling)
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
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        self.change_checked_with_snapshot(id, expected, action, |_, _| Ok(()), read)
    }
    fn change_checked_with_snapshot<T, C, F>(
        &self,
        id: i64,
        expected: Option<i64>,
        action: TaskStatus,
        authorize_task: C,
        read: F,
    ) -> Result<(TaskRecord, T)>
    where
        C: FnOnce(&rusqlite::Connection, &TaskRecord) -> Result<()>,
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        self.change_resolved_with_snapshot(
            |_| Ok((id, None)),
            expected,
            action,
            |tx, task, _| authorize_task(tx, task),
            read,
        )
    }
    fn change_resolved_with_snapshot<T, R, C, F>(
        &self,
        resolve: R,
        expected: Option<i64>,
        action: TaskStatus,
        authorize_task: C,
        mut read: F,
    ) -> Result<(TaskRecord, T)>
    where
        R: FnOnce(&rusqlite::Connection) -> Result<(i64, Option<i64>)>,
        C: FnOnce(&rusqlite::Connection, &TaskRecord, Option<i64>) -> Result<()>,
        F: FnMut(&rusqlite::Connection, &TaskRecord) -> Result<T>,
    {
        let (task, snap) = self.db_pool().write_tx(|tx| {
            let (id, study) = resolve(tx)?;
            let task = current(tx, id)?;
            authorize_task(tx, &task, study)?;
            let version = task.state_version;
            if expected.is_some_and(|v| v != version) {
                return Err(conflict(id));
            }
            if matches!(action, Pausing | Queued) {
                require_active_study_for_task_control_in(tx, &task)?;
            }
            let caps = capabilities_for(task.kind);
            let next = match (task.status, action) {
                (Queued, Pausing) if caps.supports_pause => {
                    tx.execute(
                        "UPDATE tasks SET status='paused',stage='已暂停',state_version=state_version+1,updated_at=?
                         WHERE task_id=? AND state_version=? AND status='queued'",
                        params![now(), id, version],
                    )?;
                    let updated = current(tx, id)?;
                    let snap = read(tx, &updated)?;
                    return Ok((updated, snap));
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
            let stamp = now();
            if task.kind == TaskKind::Mining && matches!(next, Cancelled | Cancelling) {
                tx.execute(
                    "UPDATE tasks SET stop_reason='user_stopped', updated_at=?1 WHERE task_id=?2",
                    params![&stamp, id],
                )?;
            }
            let updated = TaskStore::transition_task_state_in(tx, id, version, next, &stamp)?;
            if task.kind == TaskKind::Mining && matches!(next, Cancelled | Cancelling) {
                FactorService::stop_cancelled_mining_run_in(tx, id, task.run_epoch)?;
            }
            if next == Cancelled {
                match task.kind {
                    TaskKind::Curation => {
                        FactorService::fail_curation_run_for_task_in(tx, id, "cancelled")?;
                    }
                    TaskKind::Seed | TaskKind::ArenaImport => {
                        tx.execute(
                            "UPDATE tasks SET stage='cancelled', updated_at=?1 WHERE task_id=?2",
                            params![&stamp, id],
                        )?;
                    }
                    _ => {}
                }
            }
            let snap = read(tx, &updated)?;
            Ok((updated, snap))
        })?;
        let id = task.task_id;
        let (task, snap) = match task.status {
            Pausing => {
                self.signal(id, ControlSignal::Pause);
                let inactive = {
                    let _claim_guard = self.inner.claim_guard.lock().unwrap();
                    !self.inner.active.lock().unwrap().contains_key(&id)
                };
                if inactive {
                    self.finish(&task, TaskOutcome::Interrupted, 0)?;
                    self.inner.bt_changes.send_replace(());
                    let updated = self.task(id)?;
                    let snap = read(&self.db_pool().read(), &updated)?;
                    (updated, snap)
                } else {
                    (task, snap)
                }
            }
            Cancelling => {
                if self.signal_cancel_and_finalize_inactive(&task)? {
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
            let task = current(tx, id)?;
            require_active_study_for_task_control_in(tx, &task)?;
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
            qsuite_factor_service::FactorCurationService::fail_running_runs_in(
                tx,
                "interrupted by restart",
            )?;
            let mut cancelling = tx.prepare(
                "SELECT task_id, run_epoch FROM tasks WHERE kind='mining' AND status='cancelling'",
            )?;
            for row in cancelling.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))? {
                let (id, epoch) = row?;
                FactorService::stop_cancelled_mining_run_in(tx, id, epoch)?;
            }
            tx.execute("UPDATE tasks SET run_epoch=run_epoch+1,state_version=state_version+1,updated_at=?1,wait_reason=NULL,wait_started_at=NULL,
               stage=CASE status WHEN 'pausing' THEN '已暂停' ELSE stage END,
               finished_at=CASE WHEN status='cancelling' THEN ?1 END,
               status=CASE status WHEN 'pausing' THEN 'paused' WHEN 'cancelling' THEN 'cancelled' ELSE 'queued' END
               WHERE status IN ('running','pausing','cancelling')",[&stamp])?;
            Ok(paths)
        })
    }
    fn claim(
        &self,
        gate: &mut MarketGate,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<Option<ClaimedTask>> {
        // No market I/O under the registration guard, runtime lock or writer.
        let record_waits = gate.probe(&self.inner.cluster);
        let claim_start = observe::now();
        let claim_guard = self.inner.claim_guard.lock().unwrap();
        let runtime = self.inner.runtime.read().unwrap();
        let claimed = self.db_pool().write_tx(|tx| {
            // The blocking claim can wait behind a submission. Once we hold the
            // writer, later submissions cannot enter this claim's candidate set.
            if shutting_down(shutdown) {
                return Ok(None);
            }
            reconcile_seed_curation_prereqs_in(tx)?;
            let stamp = now();
            if record_waits && !TaskStore::record_market_waits_in(tx, &stamp)? {
                // A standalone scheduler has no market work left to wake for.
                *gate = MarketGate::default();
            }
            let task = TaskStore::claim_ready_task_in(
                tx,
                runtime.max_active_tasks,
                &stamp,
                gate.cutoff().as_deref(),
            )?;
            if let Some(task) = &task {
                resume_resource_waits(tx, task.task_id, task.run_epoch)?;
            }
            Ok::<_, JobsError>(task)
        })?;
        let Some(task) = claimed else {
            return Ok(None);
        };
        let commit = claim_start.map(|_| std::time::Instant::now());
        let (send, rx) = watch::channel(ControlSignal::Run);
        self.inner
            .active
            .lock()
            .unwrap()
            .insert(task.task_id, send.clone());
        // Claim and registration must remain indivisible to inactive cancellation.
        drop(runtime);
        drop(claim_guard);
        if let Some(scope) = observed_task(&task) {
            observe::event("claim", || {
                serde_json::json!({
                    "scope":scope, "kind":task.kind, "start_us":claim_start,
                    "commit_us":commit.and_then(observe::offset),
                    "enqueued_utc_us":chrono::DateTime::parse_from_rfc3339(&task.enqueued_at)
                        .ok().map(|t|t.timestamp_micros())
                })
            });
        }
        Ok(Some(ClaimedTask { task, send, rx }))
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
        let mut gate = MarketGate::default();
        let result: Result<()> = 'scheduler: loop {
            while !shutting_down(&shutdown) {
                let stop = shutdown.clone();
                let (claimed, updated) = match self
                    .blocking(move |m| Ok((m.claim(&mut gate, &stop)?, gate)))
                    .await
                {
                    Ok(result) => result,
                    Err(e) => {
                        tracing::error!(%e,"failed to claim task");
                        tokio::select! {
                            _=shutdown_requested(&mut shutdown)=>break 'scheduler Ok(()),
                            _=sleep(Duration::from_secs(1))=>continue,
                        }
                    }
                };
                gate = updated;
                let Some(ClaimedTask { task, send, rx }) = claimed else {
                    break;
                };
                let check_expiry = gate.retry_at.is_some()
                    && matches!(task.kind, TaskKind::Backtest | TaskKind::FactorEval);
                let id = task.task_id;
                // Re-read status after registering signal to close claim-to-register race.
                let epoch = task.run_epoch;
                let (post_claim_status, prior_wall_ms) = self
                    .blocking(move |m| m.claimed_status(id, epoch))
                    .await
                    .unwrap_or((task.status, None));
                match post_claim_status {
                    Cancelling | Cancelled => {
                        send.send_replace(ControlSignal::Cancel);
                    }
                    Pausing | Paused => {
                        send.send_replace(ControlSignal::Pause);
                    }
                    _ => {}
                }
                let scoped = Self {
                    inner: self.inner.clone(),
                    store: self.store.scoped(id, task.run_epoch),
                    control: Some(rx),
                    observation_claim: Some((id, task.run_epoch)),
                };
                let task_shutdown = shutdown.clone();
                let running = task.clone();
                let manager = self.clone();
                tasks.spawn(async move {
                    let start = Instant::now();
                    let ctx = TaskContext {
                        task: running,
                        manager: scoped,
                        shutdown: task_shutdown,
                        started: start.into_std(),
                    };
                    let scope = observed_task(&task);
                    let outcome = tokio::spawn(async move {
                        if let Some(s) = scope {
                            s.mark("execute");
                        }
                        let outcome = ctx.execute(check_expiry).await;
                        if let Some(s) = scope {
                            s.mark("execute_return");
                        }
                        outcome
                    })
                    .await
                    .unwrap_or_else(|e| TaskOutcome::Failed(e.to_string()));
                    let elapsed = start.elapsed().as_millis() as i64;
                    if let Some(s) = scope {
                        s.mark("finish_queued");
                    }
                    let interrupted = matches!(outcome, TaskOutcome::Interrupted);
                    let epoch = task.run_epoch;
                    if let Err(e) = manager
                        .blocking(move |m| {
                            m.finish_measured(&task, outcome, elapsed, prior_wall_ms)
                        })
                        .await
                    {
                        tracing::error!(%e,id,"task finalization failed");
                    }
                    if let Err(e) = manager.unregister(id, epoch, &send, interrupted).await {
                        tracing::error!(%e,id,"drained task cancellation failed");
                    }
                    manager.inner.combine_changed.notify_waiters();
                    manager.inner.bt_changes.send_replace(());
                    manager.inner.wake.notify_one();
                    manager.inner.autoscaler.wake.notify_one();
                });
            }
            if shutting_down(&shutdown) {
                break Ok(());
            }
            if standalone && tasks.is_empty() && gate.retry_at.is_none() {
                break Ok(());
            }
            let poll = if tasks.is_empty() {
                Duration::from_secs(2)
            } else {
                Duration::from_millis(100)
            };
            tokio::select! {
                _=shutdown_requested(&mut shutdown)=>break Ok(()),
                _=self.inner.wake.notified()=>{},
                Some(result)=tasks.join_next()=>report_task(result),
                _=wait_deadline(gate.retry_at), if gate.retry_at.is_some()=>{},
                _=sleep(poll)=>{
                    if !tasks.is_empty() {
                        let _ = self.blocking(|m| m.sync_active_control_signals()).await;
                    }
                }
            }
        };
        self.inner.cluster.changed();
        while let Some(result) = tasks.join_next().await {
            report_task(result);
        }
        result
    }
    fn sync_active_control_signals(&self) -> Result<()> {
        let ids: Vec<i64> = self.inner.active.lock().unwrap().keys().copied().collect();
        if ids.is_empty() {
            return Ok(());
        }
        for id in ids {
            let Ok(row) = self.task(id) else {
                continue;
            };
            match row.status {
                Cancelling | Cancelled => self.signal(id, ControlSignal::Cancel),
                Pausing | Paused => self.signal(id, ControlSignal::Pause),
                _ => {}
            }
        }
        Ok(())
    }
    async fn unregister(
        &self,
        id: i64,
        epoch: i64,
        sender: &watch::Sender<ControlSignal>,
        interrupted: bool,
    ) -> Result<()> {
        {
            let mut active = self.inner.active.lock().unwrap();
            if !active.get(&id).is_some_and(|s| s.same_channel(sender)) {
                return Ok(());
            }
            active.remove(&id);
        }
        // A cancel committed after an interrupted finish but before removal
        // still found this sender. Later cancels see an inactive task.
        if interrupted && *sender.borrow() == ControlSignal::Cancel {
            self.blocking(move |m| {
                let task = m.task(id)?;
                if task.run_epoch == epoch && task.status == Cancelling {
                    m.finish(&task, TaskOutcome::Interrupted, 0)?;
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    fn finish(&self, task: &TaskRecord, outcome: TaskOutcome, elapsed: i64) -> Result<()> {
        self.finish_measured(task, outcome, elapsed, None)
    }

    fn finish_measured(
        &self,
        task: &TaskRecord,
        outcome: TaskOutcome,
        elapsed: i64,
        prior_wall_ms: Option<i64>,
    ) -> Result<()> {
        let id = task.task_id;
        let scope = observed_task(task);
        if let Some(s) = scope {
            s.mark("finish_enter");
        }
        self.inner.cluster.end_epoch(id, task.run_epoch);
        let start = scope.and_then(|_| observe::now());
        let mut terminal = None;
        let result = self.db_pool().write_tx(|tx| {
            let row = current(tx, id)?;
            if row.run_epoch != task.run_epoch {
                return Err(conflict(id));
            }
            terminal = Some(row.status);
            if row.status == Completed && task.kind == TaskKind::FactorSet {
                // The publication transaction already charged through completion.
                // Settle only the remaining tail through execute()'s return, once.
                if let Some(prior) = prior_wall_ms {
                    tx.execute(
                        "UPDATE task_stats SET total_wall_ms=?1 WHERE task_id=?2
                         AND last_run_epoch=?3 AND is_finalized=1 AND total_wall_ms<?1",
                        params![prior + elapsed, id, task.run_epoch],
                    )?;
                }
                tx.execute("DELETE FROM task_resource_waits WHERE task_id=?", [id])?;
                return Ok(());
            }
            tx.execute(
                "UPDATE task_stats SET total_wall_ms=total_wall_ms+? WHERE task_id=?",
                [elapsed, id],
            )?;
            let next = match row.status {
                Cancelling => Cancelled,
                Pausing => Paused,
                Running => match outcome {
                    TaskOutcome::Interrupted
                        if matches!(task.kind, TaskKind::Curation | TaskKind::Gp) =>
                    {
                        tx.execute(
                            "UPDATE tasks SET status='queued', stage='服务重启待自动续跑',
                             state_version=state_version+1, wait_reason=NULL, wait_started_at=NULL,
                             updated_at=?1 WHERE task_id=?2 AND state_version=?3",
                            params![now(), id, row.state_version],
                        )?;
                        terminal = Some(Queued);
                        return Ok(());
                    }
                    TaskOutcome::Interrupted => return Ok(()),
                    TaskOutcome::FactorCne5(archive) => {
                        let (factor_id, window): (i64, String) = tx.query_row(
                            "SELECT factor_id,json_extract(request_json,'$.window_hash')
                             FROM factor_eval_tasks WHERE task_id=?1
                             AND study_id=?2 AND segment_seq=?3
                             AND json_extract(request_json,'$.kind')='factor_cne5'",
                            params![id, archive.study_id, archive.segment_seq],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )?;
                        match FactorService::archive_factor_cne5_if_current_in(
                            tx,
                            factor_id,
                            &archive,
                            Some(&window),
                        ) {
                            Ok(()) => Completed,
                            Err(error) => {
                                tx.execute(
                                    "UPDATE tasks SET error_message=? WHERE task_id=?",
                                    params![error.to_string(), id],
                                )?;
                                Failed
                            }
                        }
                    }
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
            let stamp = now();
            TaskStore::transition_task_state_in(tx, id, row.state_version, next, &stamp)?;
            terminal = Some(next);
            if matches!(next, Completed | Failed | Cancelled) {
                tx.execute("DELETE FROM task_resource_waits WHERE task_id=?", [id])?;
            }
            match (task.kind, next) {
                (TaskKind::Mining, Cancelled) => {
                    FactorService::stop_cancelled_mining_run_in(tx, id, task.run_epoch)?;
                }
                (TaskKind::Curation, Paused) => {
                    tx.execute(
                        "UPDATE tasks SET stage='已暂停', updated_at=?1 WHERE task_id=?2",
                        params![&stamp, id],
                    )?;
                }
                (TaskKind::Curation, Cancelled | Failed) => {
                    let msg = if next == Cancelled {
                        "cancelled"
                    } else {
                        "failed"
                    };
                    FactorService::fail_curation_run_for_task_in(tx, id, msg)?;
                }
                (TaskKind::Seed | TaskKind::ArenaImport, Cancelled) => {
                    tx.execute(
                        "UPDATE tasks SET stage='cancelled', updated_at=?1 WHERE task_id=?2",
                        params![&stamp, id],
                    )?;
                }
                (TaskKind::Seed, Failed) => {}
                _ => {}
            }
            Ok(())
        });
        if let Some(scope) = scope {
            observe::event("finish", || {
                serde_json::json!({"scope":scope,"kind":task.kind,
                "tx_start_us":start,"committed":result.is_ok(),"status":result.as_ref().ok().and(terminal),"elapsed_ms":elapsed})
            });
        }
        result
    }
}
impl TaskContext {
    async fn execute(self, check_expiry: bool) -> TaskOutcome {
        let id = self.task.task_id;
        let cp=self.manager.blocking(move|m|{
            let state=m.task(id)?;
            if state.status!=Running{return Err(conflict(id))}
            let db=m.db_pool().read();
            let cp=db.query_row("SELECT * FROM task_checkpoints WHERE task_id=?",[id],TaskCheckpoint::from_row).optional()?;
            if let Some(c)=&cp {
                validate_task_checkpoint(state.kind,&db,&m,id,c)?;
            } else if state.kind==TaskKind::Seed && db.prepare("SELECT 1 FROM study_seed_inputs WHERE task_id=?")?.exists([id])? {
                return Err(JobsError::Invalid("missing frozen seed checkpoint".into()));
            }
            if state.kind==TaskKind::Mining && db.prepare("SELECT 1 FROM mining_requests WHERE task_id=? AND response_json IS NULL AND reconcile_status='pending'")?.exists([id])?{
                return Err(JobsError::Conflict("unconfirmed LLM request requires manual reconciliation".into()))
            }
            drop(db);
            // Only an existing pin or an expired wait can pass the busy gate.
            // Verify contention once more before any compilation or dispatch.
            if check_expiry && cp.as_ref().is_none_or(|c| c.snapshot_ref.is_none())
                && market_lock::busy(&m.inner.cluster)
            {
                return Err(JobsError::External(market_lock::timeout().to_string()));
            }
            Ok(cp)
        }).await;
        match cp {
            Ok(checkpoint) => run_executor(self, checkpoint).await,
            Err(e) => TaskOutcome::Failed(e.to_string()),
        }
    }
}

fn checkpoint_inputs(kind: TaskKind, checkpoint: &TaskCheckpoint) -> Result<serde_json::Value> {
    let mut cursor = serde_json::from_str::<serde_json::Value>(&checkpoint.cursor_json)?;
    if let Some(inputs) = cursor.as_object_mut() {
        if kind == TaskKind::FactorSet {
            inputs.remove("orthogonal");
            inputs.remove(qsuite_factor_service::ROLLING_CHECKPOINT_KEY);
        }
        if matches!(kind, TaskKind::Gru | TaskKind::Combine) {
            inputs.remove(qsuite_factor_service::SHARD_CHECKPOINT_KEY);
        }
    }
    Ok(cursor)
}

fn validate_checkpoint(layout: &StorageLayout, kind: TaskKind, c: &TaskCheckpoint) -> Result<()> {
    if c.schema_version != 1
        || c.commit_seq < 0
        || (c.commit_seq == 0 && kind != TaskKind::Gp)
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
            "SELECT json_object('mining_arena_id',mining_arena_id,'segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total) FROM gru_mining_runs WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::Gp => tx.query_row(
            "SELECT json_object('config_hash',config_hash,'generations_total',generations_total,'population_size',population_size) FROM gp_mining_runs WHERE task_id=?",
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
        TaskKind::Seed => FactorService::seed_checkpoint_cursor_in(tx, task_id),
        TaskKind::ArenaImport => Ok("{}".to_owned()),
        TaskKind::Curation => tx.query_row(
            "SELECT coalesce((SELECT cursor_json FROM task_checkpoints WHERE task_id=?1),'{}')",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::FactorEval => tx.query_row(
            "SELECT json_object('segment',segment_seq,'factor_id',factor_id,'target_kind',target_kind) FROM factor_eval_tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        ),
        TaskKind::SegmentEval => tx.query_row(
            "SELECT json_object('study_id',study_id,'segment_seq',segment_seq,'factor_ids',json(factor_ids_json)) FROM study_segment_eval_tasks WHERE task_id=?",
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
        loop {
            let status = self.blocking(move |m| Ok(m.task(id)?.status)).await?;
            if !matches!(status, Cancelling | Pausing) {
                break;
            }
            let finalized = self
                .blocking(move |m| {
                    let inactive = {
                        let _claim_guard = m.inner.claim_guard.lock().unwrap();
                        !m.inner.active.lock().unwrap().contains_key(&id)
                    };
                    if inactive {
                        let row = m.task(id)?;
                        m.finish(&row, TaskOutcome::Interrupted, 0)?;
                        return Ok(true);
                    }
                    Ok(false)
                })
                .await?;
            if finalized || updates.changed().await.is_err() {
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
    ) -> Result<super::TaskViewDto> {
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
                    let arena_id: i64 = tx.query_row(
                        "SELECT mining_arena_id FROM jobs WHERE task_id = ?1",
                        [task_id],
                        |r| r.get(0),
                    )?;
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_id.to_string())?;
                    if range.status != qsuite_factor_service::MiningArenaStatus::Active {
                        return Err(conflict(task_id));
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
                    FactorService::stop_cancelled_mining_run_in(tx, task_id, task.run_epoch)?;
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
        self.retry_for_actor_with_snapshot(&crate::TaskActor::Admin, id, op_id, version, read)
    }
    pub(super) fn retry_for_actor_with_snapshot<T, F>(
        &self,
        actor: &crate::TaskActor,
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
        let combine_dates = self.combine_retry_dates(actor, id)?;
        let (record, snap) = self.db_pool().write_tx(|tx|{
            let old=current(tx,id)?;
            if !actor.can_cancel_task(old.kind, old.submitted_by.as_deref()) {
                return Err(JobsError::Forbidden("not authorized to retry this task".into()));
            }
            if let Some(existing)=tx.query_row("SELECT task_id FROM task_retries WHERE source_task_id=? AND op_id=?",params![id,op_id],|r|r.get(0)).optional()?{
                let record = current(tx,existing)?;
                let snap = read(tx, &record)?;
                return Ok((record, snap));
            }
            let study = if let Some(study_id) = old.study_id {
                let study = FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
                if study.status != StudyStatus::Active {
                    return Err(JobsError::Conflict(format!(
                        "study {} is {} and read-only",
                        study.name, study.status
                    )));
                }
                Some(study)
            } else {
                None
            };
            if version.is_some_and(|v| v != old.state_version) {
                return Err(conflict(id));
            }
            if !matches!(old.status, Cancelled | Completed | Failed) {
                return Err(conflict(id));
            }
            if old.kind == TaskKind::FactorSet
                && (!matches!(old.status, Cancelled | Failed) || study.is_none())
            {
                return Err(conflict(id));
            }
            if let Some(study) = study {
                if old.kind == TaskKind::FactorSet && !qsuite_factor_service::is_editable_study(&study) {
                    return Err(conflict(id));
                }
                if matches!(old.kind, TaskKind::Gru | TaskKind::Combine)
                    && !study.is_phase_active(PhaseKind::FactorCombine)
                {
                    return Err(conflict(id));
                }
                if old.kind == TaskKind::Seed
                    && (!study.can_sync_factors()
                        || tx
                            .prepare(
                                "SELECT 1 FROM tasks
                                 WHERE study_id=?1 AND kind='seed'
                                   AND status IN ('queued','running','pausing','cancelling')",
                            )?
                            .exists([study.id])?)
                {
                    return Err(conflict(id));
                }
                let table = match old.kind {
                    TaskKind::Gru => Some("gru_mining_runs"),
                    TaskKind::FactorSet => Some("study_factor_set_tasks"),
                    TaskKind::Seed => Some("study_seed_runs"),
                    TaskKind::Combine => Some("study_combine_runs"),
                    TaskKind::Backtest => Some("backtest_tasks"),
                    TaskKind::FactorEval => Some("factor_eval_tasks"),
                    _ => None,
                };
                if let Some(table) = table
                    && !tx
                        .prepare(&format!(
                            "SELECT 1 FROM {table} WHERE task_id=? AND segment_seq=?"
                        ))?
                        .exists(params![id, study.current_segment_seq])?
                {
                    return Err(conflict(id));
                }
            } else {
                let arena_id: Option<i64> = match old.kind {
                    TaskKind::Mining => tx.query_row("SELECT mining_arena_id FROM jobs WHERE task_id=?", [id], |r| r.get(0)).optional()?,
                    TaskKind::Gru => tx.query_row("SELECT mining_arena_id FROM gru_mining_runs WHERE task_id=?", [id], |r| r.get(0)).optional()?.flatten(),
                    TaskKind::Gp => tx.query_row("SELECT mining_arena_id FROM gp_mining_runs WHERE task_id=?", [id], |r| r.get(0)).optional()?,
                    TaskKind::FactorEval => tx.query_row("SELECT mining_arena_id FROM factor_eval_tasks WHERE task_id=?", [id], |r| r.get(0)).optional()?.flatten(),
                    _ => None,
                };
                if let Some(rid) = arena_id {
                    let range = FactorService::resolve_mining_arena_in(tx, &rid.to_string())?;
                    if range.status != qsuite_factor_service::MiningArenaStatus::Active {
                        return Err(conflict(id));
                    }
                } else if matches!(old.kind, TaskKind::Mining | TaskKind::Gru | TaskKind::Gp | TaskKind::FactorEval) {
                    return Err(conflict(id));
                }
            }
            if old.kind == TaskKind::Curation
                && tx
                    .prepare("SELECT 1 FROM tasks WHERE kind='curation' AND status IN ('queued','running','pausing','paused','cancelling') UNION ALL SELECT 1 FROM factor_curation_runs WHERE status='running'")?
                    .exists([])?
            {
                return Err(conflict(id));
            }
            let (original_combine_name, combine_plan, reuse) = if old.kind == TaskKind::Combine {
                FactorService::prepare_combine_retry_in(tx, id, combine_dates.as_deref())?
            } else {
                (None, String::new(), None)
            };
            let stamp = now();
            let new = TaskStore::create_task_with_submitter_in(
                tx,
                old.kind,
                &old.title,
                old.study_id,
                old.priority,
                Some(id),
                actor.submitted_by(),
                &stamp,
            )?;
            let sql=match old.kind{
                TaskKind::Gru=>{
                    tx.execute("UPDATE tasks SET progress_unit='试验', progress_total=?2 WHERE task_id=?1",params![new, old.progress_total])?;
                    // Keep the frozen selection and projection. The new task checks
                    // observations against its own binding before any training.
                    if tx.execute("INSERT INTO gru_mining_runs(task_id,mining_arena_id,study_id,segment_seq,config_hash,config_toml,trials_total,total_accepted,training_plan_json)
                          SELECT ?1,mining_arena_id,study_id,segment_seq,config_hash,config_toml,trials_total,0,
                            CASE WHEN json_type(training_plan_json,'$.cne5_observation_digest') IS NULL THEN training_plan_json
                                 ELSE json_remove(training_plan_json,'$.cne5_observation_digest') END
                          FROM gru_mining_runs WHERE task_id=?2",params![new,id])?!=1{return Err(conflict(id))}
                    let committed_attempts: i64 = tx.query_row(
                        "SELECT COUNT(*) FROM gru_mining_attempts WHERE run_id=?1",
                        [id],
                        |r| r.get(0),
                    )?;
                    if committed_attempts == 0 {
                        tx.execute(
                            "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,artifact_refs,updated_at)
                             SELECT ?1,schema_version,commit_seq,snapshot_ref,cursor_json,artifact_refs,?2
                             FROM task_checkpoints
                             WHERE task_id=?3 AND json_type(cursor_json,'$.shard_checkpoint') IS NOT NULL",
                            params![new, stamp, id],
                        )?;
                    }
                    None
                }
                TaskKind::Gp=>{
                    tx.execute("UPDATE tasks SET stage='gp_seeding', progress_unit='generations', progress_total=?2 WHERE task_id=?1",params![new, old.progress_total])?;
                    if tx.execute("INSERT INTO gp_mining_runs(task_id,mining_arena_id,name,config_hash,config_json,seed_mode,rng_seed,generations_total,generations_completed,population_size,created_at,updated_at)
                          SELECT ?1,mining_arena_id,name,config_hash,config_json,seed_mode,rng_seed,generations_total,0,population_size,?2,?2 FROM gp_mining_runs WHERE task_id=?3",params![new,stamp,id])?!=1{return Err(conflict(id))}
                    if matches!(old.status, Failed | Cancelled) {
                        FactorService::copy_gp_checkpoint_progress_in(tx, id, new)?;
                    }
                    None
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
                    tx.execute("UPDATE tasks SET stage='排队等待执行',progress_total=?,progress_unit=? WHERE task_id=?",params![old.progress_total,old.progress_unit.as_deref().unwrap_or("因子"),new])?;
                    None
                }
                TaskKind::Mining=>{
                    tx.execute("UPDATE tasks SET progress_unit='轮' WHERE task_id=?",[new])?;
                    tx.execute("INSERT INTO jobs(task_id,pricing_model,currency,max_cost_per_factor,window_secs,max_total_cost,max_total_output_tokens,max_waves,model_id,reasoning_effort,mining_arena_id,config_toml)
                    SELECT ?1,pricing_model,currency,max_cost_per_factor,window_secs,max_total_cost,max_total_output_tokens,max_waves,model_id,reasoning_effort,mining_arena_id,config_toml FROM jobs WHERE task_id=?3",params![new,stamp,id])?;
                    None
                }
                TaskKind::Curation=>{
                    tx.execute("UPDATE tasks SET stage='排队等待执行',progress_unit='因子' WHERE task_id=?",[new])?;
                    Some("INSERT INTO curation_tasks(task_id,params_json,summary_json,active_ms)
                          SELECT ?1,params_json,json_object('mode',json_extract(summary_json,'$.mode'),'kept_count',0,'dup_count',0,'low_quality_count',0,'detail',json('{}')),0 FROM curation_tasks WHERE task_id=?3")
                }
                TaskKind::Seed=>{
                    tx.execute("UPDATE tasks SET stage='queued',progress_unit='因子' WHERE task_id=?",[new])?;
                    Some("INSERT INTO study_seed_runs(task_id,study_id,segment_seq,options_json)
                    SELECT ?1,study_id,segment_seq,options_json FROM study_seed_runs WHERE task_id=?3")
                }
                TaskKind::ArenaImport => return Err(conflict(id)),
                TaskKind::Combine=>{
                    let resolved_name=match original_combine_name.as_deref(){
                        Some(name)=>Some(resolve_retry_name(tx,name,|db,candidate|{
                            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM factors WHERE name=?1) OR EXISTS(SELECT 1 FROM study_combine_runs r JOIN tasks t ON t.task_id=r.task_id WHERE r.target_name=?1 AND t.status IN ('queued','running','pausing','paused'))",[candidate],|r|r.get(0))?)
                        })?),
                        None=>None,
                    };
                    if let (Some(orig),Some(next))=(original_combine_name.as_deref(),resolved_name.as_deref()) && orig!=next {
                        tx.execute("UPDATE tasks SET title=?1 WHERE task_id=?2",params![old.title.replace(orig,next),new])?;
                    }
                    tx.execute("UPDATE tasks SET progress_unit='折' WHERE task_id=?",[new])?;
                    if tx.execute("INSERT INTO study_combine_runs(task_id,study_id,segment_seq,target_name,description,tags_json,base_factor_id,input_factor_ids_json,combine_config_json,factor_set_id,training_plan_json,reuse_factor_id)
                        SELECT ?1,study_id,segment_seq,?4,description,tags_json,base_factor_id,input_factor_ids_json,combine_config_json,factor_set_id,?5,?6 FROM study_combine_runs WHERE task_id=?3",params![new,stamp,id,resolved_name,combine_plan,reuse])?!=1{return Err(conflict(id))}
                    None
                }
                TaskKind::Backtest=>{
                    let orig_name:Option<String>=tx.query_row("SELECT name FROM backtest_tasks WHERE task_id=?",[id],|r|r.get(0)).optional()?.flatten();
                    let resolved_name=match orig_name.as_deref(){
                        Some(name)=>Some(resolve_retry_name(tx,name,|db,candidate|{
                            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM backtest_runs WHERE name=?1) OR EXISTS(SELECT 1 FROM backtest_tasks bt JOIN tasks t ON t.task_id=bt.task_id WHERE bt.name=?1 AND t.status IN ('queued','running','pausing','paused'))",[candidate],|r|r.get(0))?)
                        })?),
                        None=>None,
                    };
                    if let (Some(orig),Some(next))=(orig_name.as_deref(),resolved_name.as_deref()) && orig!=next {
                        tx.execute("UPDATE tasks SET title=?1 WHERE task_id=?2",params![old.title.replace(orig,next),new])?;
                    }
                    tx.execute("UPDATE tasks SET progress_unit='交易日' WHERE task_id=?",[new])?;
                    if tx.execute("INSERT INTO backtest_tasks(task_id,study_id,segment_seq,name,strategy_id,strategy_build_id,request_json)
                        SELECT ?1,study_id,segment_seq,?4,strategy_id,strategy_build_id,request_json FROM backtest_tasks WHERE task_id=?3",params![new,stamp,id,resolved_name])?!=1{return Err(conflict(id))}
                    None
                }
                TaskKind::FactorEval=>{
                    let factor_id: Option<i64> = tx.query_row(
                        "SELECT factor_id FROM factor_eval_tasks WHERE task_id=?", [id], |r| r.get(0),
                    )?;
                    if let Some(fid) = factor_id {
                        FactorService::require_combine_inputs_in(tx, fid)?;
                    }
                    Some("INSERT INTO factor_eval_tasks(task_id,mining_arena_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
                    SELECT ?1,mining_arena_id,study_id,segment_seq,factor_id,target_kind,request_json,?2,?2 FROM factor_eval_tasks WHERE task_id=?3")
                },
                TaskKind::SegmentEval=>{
                    let (study_id, segment_seq, raw_ids): (i64, i32, String) = tx.query_row(
                        "SELECT study_id, segment_seq, factor_ids_json FROM study_segment_eval_tasks WHERE task_id=?1",
                        [id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )?;
                    let study = FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
                    if study.status != StudyStatus::Active || segment_seq > study.current_segment_seq {
                        return Err(conflict(id));
                    }
                    let dup_active: bool = tx
                        .prepare(
                            "SELECT 1 FROM study_segment_eval_tasks se
                             INNER JOIN tasks t ON t.task_id=se.task_id
                             WHERE se.study_id=?1 AND se.segment_seq=?2
                               AND t.status IN ('queued','running','pausing','paused','cancelling')",
                        )?
                        .exists(params![study_id, segment_seq])?;
                    if dup_active {
                        return Err(conflict(id));
                    }
                    let pending_ids: Vec<i64> = tx
                        .prepare(
                            "SELECT CAST(j.value AS INTEGER) FROM json_each(?1) j
                             WHERE NOT EXISTS(
                                 SELECT 1 FROM study_segment_evals sse
                                 WHERE sse.study_id=?2 AND sse.segment_seq=?3
                                   AND sse.factor_id=CAST(j.value AS INTEGER)
                             )
                             ORDER BY CAST(j.value AS INTEGER)",
                        )?
                        .query_map(params![raw_ids, study_id, segment_seq], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?;
                    if pending_ids.is_empty() {
                        return Err(conflict(id));
                    }
                    for &fid in &pending_ids {
                        FactorService::require_combine_inputs_in(tx, fid)?;
                    }
                    let after_combine: i64 = tx.query_row(
                        "SELECT coalesce(max(task_id), 0) FROM study_combine_runs WHERE study_id=?1",
                        [study_id],
                        |r| r.get(0),
                    )?;
                    tx.execute(
                        "UPDATE tasks SET stage='样本段补评', progress_total=?1, progress_unit='模型' WHERE task_id=?2",
                        params![pending_ids.len() as i64, new],
                    )?;
                    tx.execute(
                        "INSERT INTO study_segment_eval_tasks(task_id, study_id, segment_seq, after_combine_task_id, factor_ids_json, consecutive_failures)
                         VALUES(?1, ?2, ?3, ?4, ?5, 0)",
                        params![new, study_id, segment_seq, after_combine, serde_json::to_string(&pending_ids)?],
                    )?;
                    None
                }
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

fn is_readonly_study_task_in(tx: &rusqlite::Connection, task: &TaskRecord) -> Result<bool> {
    if task.kind != TaskKind::FactorEval {
        return Ok(false);
    }
    let is_ro: bool = tx
        .query_row(
            "SELECT COALESCE(json_extract(request_json, '$.kind'), '') IN ('score_export','factor_corr','market_stats')
             FROM factor_eval_tasks WHERE task_id = ?1",
            [task.task_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false);
    Ok(is_ro)
}

fn require_active_study_for_task_control_in(
    tx: &rusqlite::Connection,
    task: &TaskRecord,
) -> Result<()> {
    let Some(study_id) = task.study_id else {
        return Ok(());
    };
    if is_readonly_study_task_in(tx, task)? {
        return Ok(());
    }
    let study = FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
    if study.status != StudyStatus::Active {
        return Err(JobsError::Conflict(format!(
            "study {} is {} and read-only",
            study.name, study.status
        )));
    }
    Ok(())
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

// A prerequisite can fail before the seed ever occupies an execution slot.
// Close only the still-bound seed without registering an attempt or a new epoch.
fn fail_waiting_seed_in(
    tx: &Transaction<'_>,
    seed: &TaskRecord,
    curation: &TaskRecord,
    stamp: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE tasks AS seed SET status='failed', stage='failed',
                error_message=printf('prerequisite curation task #%d ended with status %Q', c.task_id, c.status),
                state_version=seed.state_version+1, finished_at=?1, updated_at=?1,
                wait_reason=NULL, wait_started_at=NULL
         FROM study_seed_runs r JOIN tasks c ON c.task_id=r.curation_task_id
         WHERE seed.task_id=r.task_id AND seed.task_id=?2 AND seed.kind='seed'
           AND seed.status='queued' AND seed.state_version=?3 AND seed.run_epoch=?4
           AND c.task_id=?5 AND c.kind='curation' AND c.run_epoch=?6
           AND c.state_version=?7 AND c.status IN ('failed','cancelled')",
        params![stamp, seed.task_id, seed.state_version, seed.run_epoch, curation.task_id, curation.run_epoch, curation.state_version],
    )?;
    Ok(())
}

/// Reconciles queued `TaskKind::Seed` runs with `auto_curate = true` against managed
/// single-flight `TaskKind::Curation` prerequisites BEFORE claiming execution slots,
/// preventing single-slot deadlocks and never cancelling shared curation on seed cancel.
fn reconcile_seed_curation_prereqs_in(tx: &Transaction<'_>) -> Result<()> {
    let stamp = now();
    // 1. Inspect queued seeds already waiting on a prerequisite curation task.
    let waiting: Vec<(i64, i64, Option<i64>)> = tx
        .prepare(
            "SELECT r.task_id, r.curation_task_id, r.curation_target_max_factor_id
             FROM study_seed_runs r
             JOIN tasks t ON t.task_id = r.task_id
             WHERE t.status = 'queued' AND r.curation_task_id IS NOT NULL
             ORDER BY r.task_id ASC",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (seed_id, cur_id, max_fid) in waiting {
        match TaskStore::get_task_in(tx, cur_id)? {
            Some(cur) if matches!(cur.status, Failed | Cancelled) => {
                fail_waiting_seed_in(tx, &current(tx, seed_id)?, &cur, &stamp)?;
            }
            Some(TaskRecord {
                status: Completed, ..
            })
            | None => {
                let upper = max_fid.unwrap_or(i64::MAX);
                let still_pending: i64 = tx.query_row(
                    "SELECT count(*) FROM factors f
                     WHERE f.kind = 'expr' AND f.id <= ?1
                       AND NOT EXISTS (SELECT 1 FROM factor_curations fc WHERE fc.factor_id = f.id)",
                    [upper],
                    |r| r.get(0),
                )?;
                if still_pending == 0 {
                    tx.execute(
                        "UPDATE study_seed_runs SET curation_task_id = NULL WHERE task_id = ?1",
                        [seed_id],
                    )?;
                    tx.execute(
                        "UPDATE tasks SET stage='queued', wait_reason=NULL, wait_started_at=NULL, updated_at=?1
                         WHERE task_id=?2 AND status='queued'",
                        params![&stamp, seed_id],
                    )?;
                } else {
                    // Incompatible/partial curation finished; re-evaluate and bind a new one below.
                    tx.execute(
                        "UPDATE study_seed_runs SET curation_task_id = NULL, curation_target_max_factor_id = NULL WHERE task_id = ?1",
                        [seed_id],
                    )?;
                }
            }
            _ => {
                // Still active (queued/running/pausing/paused/cancelling); keep seed unclaimable.
            }
        }
    }

    // 2. Evaluate queued seeds with auto_curate=true that haven't yet checked pending curation.
    let unchecked: Vec<(i64, String, Option<String>)> = tx
        .prepare(
            "SELECT r.task_id, r.options_json, t.submitted_by
             FROM study_seed_runs r
             JOIN tasks t ON t.task_id = r.task_id
             WHERE t.status = 'queued'
               AND r.curation_task_id IS NULL
               AND r.curation_target_max_factor_id IS NULL
             ORDER BY r.task_id ASC",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (seed_id, opts_json, submitted_by) in unchecked {
        let auto_curate = serde_json::from_str::<serde_json::Value>(&opts_json)
            .ok()
            .and_then(|v| v.get("auto_curate").and_then(|b| b.as_bool()))
            .unwrap_or(true);
        if !auto_curate {
            tx.execute(
                "UPDATE study_seed_runs SET curation_target_max_factor_id = 0 WHERE task_id = ?1",
                [seed_id],
            )?;
            continue;
        }
        let (pending_count, max_factor_id): (i64, i64) = tx.query_row(
            "SELECT count(*), coalesce(max(f.id), 0) FROM factors f
             WHERE f.kind = 'expr'
               AND NOT EXISTS (SELECT 1 FROM factor_curations fc WHERE fc.factor_id = f.id)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if pending_count == 0 {
            tx.execute(
                "UPDATE study_seed_runs SET curation_target_max_factor_id = 0 WHERE task_id = ?1",
                [seed_id],
            )?;
            continue;
        }
        let existing_curation: Option<i64> = tx
            .query_row(
                "SELECT task_id FROM tasks
                 WHERE kind = 'curation' AND status IN ('queued','running','pausing','paused','cancelling')
                 ORDER BY task_id ASC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let cur_task_id = match existing_curation {
            Some(id) => id,
            None => {
                let options = crate::CurationParams {
                    market: qsuite_core::MarketDomain::CnA,
                    anchor_config: None,
                    mode: qsuite_factor_service::CurationRunMode::Incremental,
                    batch_size: None,
                };
                crate::store::Store::insert_curation_task_in(
                    tx,
                    &options,
                    pending_count,
                    submitted_by.as_deref(),
                    &stamp,
                )?
            }
        };
        tx.execute(
            "UPDATE study_seed_runs SET curation_task_id = ?1, curation_target_max_factor_id = ?2
             WHERE task_id = ?3",
            params![cur_task_id, max_factor_id, seed_id],
        )?;
        tx.execute(
            "UPDATE tasks SET stage='curating', updated_at=?1 WHERE task_id=?2 AND status='queued'",
            params![&stamp, seed_id],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod drained_cancel_tests;

#[cfg(test)]
mod gp_drain_tests;

#[cfg(test)]
mod tests {
    mod curation_prerequisite;
    use super::*;

    #[test]
    fn recovery_carries_the_latest_unfinished_wait_per_chunk_once() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let store = crate::store::Store::open(&layout, &StorageSettings::default(), false).unwrap();
        store.pool().write_tx(|tx| {
        tx.execute_batch(
            "INSERT INTO tasks(task_id,kind,title,priority,status,run_epoch,created_at,enqueued_at,updated_at)
             VALUES(42,'combine','training',2,'running',4,'1','1','1'),(43,'seed','other',2,'paused',3,'1','1','1');
             INSERT INTO task_resource_waits VALUES(42,1,'a',9000,'memory','1'),
               (42,2,'a',100,'slot','2'),(42,2,'b',320,'temporary_disk','2'),
               (42,4,'b',450,'memory','3'),(43,1,'a',9900,'worker','1');"
        )?;
        resume_resource_waits(tx, 42, 4)?;
        resume_resource_waits(tx, 42, 4)?;
        Ok::<_, JobsError>(())
        }).unwrap();
        let db = store.pool().read();
        let rows:Vec<(i64,i64,String,i64,String)>=db.prepare(
            "SELECT task_id,run_epoch,chunk_key,elapsed_wait_ms,last_reason FROM task_resource_waits ORDER BY task_id,chunk_key"
        ).unwrap().query_map([],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap()
            .collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!(
            rows,
            [
                (42, 4, "a".into(), 100, "slot".into()),
                (42, 4, "b".into(), 450, "memory".into()),
                (43, 1, "a".into(), 9900, "worker".into()),
            ]
        );
    }
    use qsuite_factor_service::{
        CreateStudyInput, FactorService, PhaseKind, StudyPhaseBinding, StudySeedOptions,
        StudySegmentInput,
    };
    use qsuite_storage::{PathSource, StorageLayout, StorageSettings};

    fn create_test_study(
        factors: &FactorService,
        name: &str,
        set_default: bool,
    ) -> qsuite_factor_service::StudyRecord {
        factors
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-03".into(),
                    end_date: None,
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
            })
            .unwrap()
    }

    #[test]
    fn reconcile_seed_auto_curate_creates_valid_curation_checkpoint_and_claims_it() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let store = crate::store::Store::open(&layout, &StorageSettings::default(), false).unwrap();
        let factors = FactorService::from_pool(store.pool().clone());

        let study1 = create_test_study(&factors, "s-auto-1", true);
        let mk = |name: &str, expr: &str| {
            let checked =
                qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, expr).unwrap();
            let outcome = factors
                .create_factor(qsuite_factor_service::CreateFactorCmd {
                    market: qsuite_core::MarketDomain::CnA,
                    name: Some(name),
                    description: None,
                    definition: qsuite_factor_service::FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                    on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
                })
                .unwrap();
            let f = match outcome {
                qsuite_factor_service::CreateFactorOutcome::Created { factor }
                | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => {
                    factor
                }
            };
            factors
                .attach_factor_to_study(
                    study1.id,
                    f.id,
                    qsuite_factor_service::StudyFactorOrigin::Manual,
                )
                .unwrap()
        };
        let f1 = mk("f_pending_1", "[steps]\noutput = 'close'");
        let f2 = mk("f_pending_2", "[steps]\noutput = 'open'");
        assert!(f2.id > f1.id);

        let seed1 = factors
            .create_study_seed_run(Some("s-auto-1"), &StudySeedOptions { auto_curate: true })
            .unwrap();

        let claimed = store
            .pool()
            .write_tx(|tx| {
                reconcile_seed_curation_prereqs_in(tx)?;
                Ok::<_, JobsError>(TaskStore::claim_next_task_in(tx, 1, &now())?)
            })
            .unwrap()
            .expect("prerequisite curation task must be claimed");
        let cur_id = claimed.task_id;
        assert_eq!(claimed.kind, TaskKind::Curation);
        assert_ne!(cur_id, seed1.id);

        let (schema_version, commit_seq): (i64, i64) = store
            .pool()
            .read()
            .query_row(
                "SELECT schema_version, commit_seq FROM task_checkpoints WHERE task_id = ?1",
                [cur_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(schema_version, 1);
        assert_eq!(commit_seq, 1);

        let cp = store.background_checkpoint(cur_id).unwrap();
        assert!(!cp.initialized);
        assert!(cp.wave.is_none());
        assert!(cp.last_run_id.is_none());

        let bg = store.get_background_task(cur_id).unwrap();
        assert_eq!(bg.progress_total, 2);
        let cur = store.curation_task(cur_id).unwrap();
        assert_eq!(cur.task_id, cur_id);

        let (bound_cur, max_fid): (Option<i64>, Option<i64>) = store
            .pool()
            .read()
            .query_row(
                "SELECT curation_task_id, curation_target_max_factor_id
                 FROM study_seed_runs WHERE task_id = ?1",
                [seed1.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(bound_cur, Some(cur_id));
        assert_eq!(max_fid, Some(f2.id));

        let (seed_status, seed_stage): (String, Option<String>) = store
            .pool()
            .read()
            .query_row(
                "SELECT status, stage FROM tasks WHERE task_id = ?1",
                [seed1.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(seed_status, "queued");
        assert_eq!(seed_stage.as_deref(), Some("curating"));

        // A second queued auto_curate seed must reuse the active curation task.
        create_test_study(&factors, "s-auto-2", false);
        let seed2 = factors
            .create_study_seed_run(Some("s-auto-2"), &StudySeedOptions { auto_curate: true })
            .unwrap();
        store
            .pool()
            .write_tx(|tx| {
                reconcile_seed_curation_prereqs_in(tx)?;
                Ok::<_, JobsError>(())
            })
            .unwrap();

        let (bound_cur_2, cur_count): (Option<i64>, i64) = {
            let db = store.pool().read();
            let bound = db
                .query_row(
                    "SELECT curation_task_id FROM study_seed_runs WHERE task_id = ?1",
                    [seed2.id],
                    |r| r.get(0),
                )
                .unwrap();
            let count = db
                .query_row(
                    "SELECT count(*) FROM tasks WHERE kind = 'curation'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            (bound, count)
        };
        assert_eq!(bound_cur_2, Some(cur_id));
        assert_eq!(cur_count, 1);
    }

    #[test]
    fn gru_and_combine_validate_checkpoint_strip_shard_checkpoint_and_handle_legacy_range_key() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let study = factors
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "ckpt-val",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-03".into(),
                    end_date: None,
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
            })
            .unwrap();
        for expr in ["open / close", "high / close"] {
            let checked = qsuite_factor::compile_expr(
                qsuite_core::MarketDomain::CnA,
                &format!("[steps]\noutput = '{expr}'"),
            )
            .unwrap();
            let outcome = factors
                .create_factor(qsuite_factor_service::CreateFactorCmd {
                    market: qsuite_core::MarketDomain::CnA,
                    name: None,
                    description: None,
                    definition: qsuite_factor_service::FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                    on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
                })
                .unwrap();
            let id = match outcome {
                qsuite_factor_service::CreateFactorOutcome::Created { factor }
                | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => {
                    factor.id
                }
            };
            factors
                .attach_factor_to_study(
                    study.id,
                    id,
                    qsuite_factor_service::StudyFactorOrigin::Manual,
                )
                .unwrap();
        }
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?",
                    [study.id],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();

        let gru_run = factors
            .create_gru_mining_run(qsuite_factor_service::CreateGruMiningRunInput {
                mining_arena_id: None,
                study_id: Some(study.id),
                segment_seq: Some(1),
                trials_total: 1,
                config_hash: "h1",
                config_toml: "",
            })
            .unwrap();
        let combine_run = factors
            .create_study_combine_run(
                Some(&study.id.to_string()),
                &qsuite_factor_service::CreateStudyCombineRunInput::default(),
            )
            .unwrap();

        let (gru_cursor, combine_cursor) = manager
            .db_pool()
            .write_tx(|tx| {
                let g = initial_checkpoint_cursor_in(tx, gru_run.id, TaskKind::Gru)?;
                let c = initial_checkpoint_cursor_in(tx, combine_run.id, TaskKind::Combine)?;
                Ok::<_, rusqlite::Error>((g, c))
            })
            .unwrap();

        let mut g_obj: serde_json::Value = serde_json::from_str(&gru_cursor).unwrap();
        g_obj["shard_checkpoint"] = serde_json::json!({"version": 1, "completed": {}});
        let g_cp = TaskCheckpoint {
            task_id: gru_run.id,
            schema_version: 1,
            commit_seq: 1,
            snapshot_ref: None,
            cursor_json: g_obj.to_string(),
            artifact_refs: None,
            updated_at: now(),
        };
        let db = manager.db_pool().read();
        GruExecutor
            .validate_checkpoint(&db, &manager, gru_run.id, &g_cp)
            .unwrap();

        // Legacy GRU row missing mining_arena_id (when expected is NULL) still passes.
        let mut legacy = g_obj.clone();
        legacy.as_object_mut().unwrap().remove("mining_arena_id");
        let legacy_cp = TaskCheckpoint {
            cursor_json: legacy.to_string(),
            ..g_cp.clone()
        };
        GruExecutor
            .validate_checkpoint(&db, &manager, gru_run.id, &legacy_cp)
            .unwrap();

        // Tampered config_hash is rejected.
        let mut bad_g = g_obj;
        bad_g["config_hash"] = serde_json::json!("tampered");
        assert!(
            GruExecutor
                .validate_checkpoint(
                    &db,
                    &manager,
                    gru_run.id,
                    &TaskCheckpoint {
                        cursor_json: bad_g.to_string(),
                        ..g_cp
                    },
                )
                .is_err()
        );

        // Combine checkpoint strips shard_checkpoint cleanly.
        let mut c_obj: serde_json::Value = serde_json::from_str(&combine_cursor).unwrap();
        c_obj["shard_checkpoint"] = serde_json::json!({"version": 1, "completed": {}});
        let c_cp = TaskCheckpoint {
            task_id: combine_run.id,
            schema_version: 1,
            commit_seq: 1,
            snapshot_ref: None,
            cursor_json: c_obj.to_string(),
            artifact_refs: None,
            updated_at: now(),
        };
        CombineExecutor
            .validate_checkpoint(&db, &manager, combine_run.id, &c_cp)
            .unwrap();
    }

    #[test]
    fn gru_manual_retry_carries_shard_checkpoint_only_without_committed_attempts() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let arena = factors
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gru-retry-arena",
                description: "",
                start_date: "2024-01-01",
                end_date: "2024-01-31",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();

        let make_failed_gru = |hash: &str| {
            let run = factors
                .create_gru_mining_run(qsuite_factor_service::CreateGruMiningRunInput {
                    mining_arena_id: Some(arena.id),
                    study_id: None,
                    segment_seq: None,
                    trials_total: 1,
                    config_hash: hash,
                    config_toml: "",
                })
                .unwrap();
            let ckpt = serde_json::json!({
                "version": 1,
                "completed": { "0": { "fold_start": 0, "fold_end": 2 } }
            });
            factors
                .update_gru_mining_run(qsuite_factor_service::UpdateGruMiningRunInput {
                    run_id: run.id,
                    status: qsuite_factor_service::GruMiningRunStatus::Running,
                    error_message: None,
                })
                .unwrap();
            let epoch: i64 = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT run_epoch FROM tasks WHERE task_id = ?",
                    [run.id],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                factors
                    .save_shard_checkpoint(run.id, epoch, Some(&ckpt))
                    .unwrap()
            );
            factors
                .update_gru_mining_run(qsuite_factor_service::UpdateGruMiningRunInput {
                    run_id: run.id,
                    status: qsuite_factor_service::GruMiningRunStatus::Failed,
                    error_message: Some("worker disconnected".into()),
                })
                .unwrap();
            run.id
        };

        // Case 1: 0 committed attempts -> shard_checkpoint copied and valid.
        let old_id = make_failed_gru("h-zero");
        let (retried, _) = manager
            .retry_for_actor_with_snapshot(
                &crate::TaskActor::Admin,
                old_id,
                "op-zero",
                None,
                |_, _| Ok(()),
            )
            .unwrap();
        let copied = factors
            .load_shard_checkpoint(retried.task_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            copied.payload.unwrap()["completed"]["0"]["fold_end"],
            serde_json::json!(2)
        );
        let cp = manager
            .db_pool()
            .write_tx(|tx| TaskStore::get_checkpoint_in(tx, retried.task_id))
            .unwrap()
            .unwrap();
        let db = manager.db_pool().read();
        GruExecutor
            .validate_checkpoint(&db, &manager, retried.task_id, &cp)
            .unwrap();
        drop(db);

        // Case 2: >=1 committed attempt -> old shard_checkpoint is NOT copied.
        let old_id_2 = make_failed_gru("h-one");
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO gru_mining_attempts(run_id,trial_index,spec_hash,candidate_json,outcome,diagnostic_json,elapsed_ms,created_at)
                     VALUES(?1,0,'ch','{}','train_failed','{}',10,?2)",
                    params![old_id_2, now()],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let (retried_2, _) = manager
            .retry_for_actor_with_snapshot(
                &crate::TaskActor::Admin,
                old_id_2,
                "op-one",
                None,
                |_, _| Ok(()),
            )
            .unwrap();
        assert!(
            factors
                .load_shard_checkpoint(retried_2.task_id)
                .unwrap()
                .and_then(|s| s.payload)
                .is_none()
        );
    }

    #[tokio::test]
    async fn gp_retry_and_resume_failed_preserve_checkpoint_and_progress() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let factors = manager.factor_service();
        let arena = factors
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gp-resume-arena",
                description: "",
                start_date: "2024-01-01",
                end_date: "2024-12-31",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        let cfg = qsuite_factor_types::gp::GpMineConfig::default();
        let run = factors
            .create_gp_mining_run(qsuite_factor_service::CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name: "gp-resume-run",
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                qsuite_factor_service::FactorService::record_gp_generation_in(
                    tx,
                    run.task_id,
                    &qsuite_factor_types::gp::GpGenerationSummary {
                        generation: 0,
                        evaluated_count: 15,
                        dedup_skipped_count: 3,
                        viable_count: 5,
                        best_fitness: Some(1.4),
                        best_train_icir: Some(1.1),
                        median_train_icir: Some(0.5),
                        mean_ast_nodes: 6.0,
                        mean_ast_depth: 3.0,
                        unique_skeletons: 12,
                        hall_of_fame_count: 4,
                        elapsed_ms: 40,
                    },
                    15,
                    3,
                    4,
                    Some(1.1),
                )?;
                tx.execute(
                    "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, snapshot_ref, cursor_json, artifact_refs, updated_at)
                     VALUES(?1, 1, 1, NULL, '{\"gen\":1}', NULL, ?2)",
                    params![run.task_id, now()],
                )?;
                tx.execute(
                    "UPDATE tasks SET status = 'failed', stage = 'gp_evolving', state_version = 3 WHERE task_id = ?1",
                    [run.task_id],
                )?;
                Ok::<_, JobsError>(())
            })
            .unwrap();

        let resumed = manager
            .resume_range_gp_run_for_actor(
                &crate::TaskActor::Admin,
                arena.id.to_string(),
                run.task_id,
            )
            .await
            .unwrap();
        assert_ne!(resumed.task_id, run.task_id);
        assert_eq!(resumed.generations_completed, 1);
        assert_eq!(resumed.total_evaluated, 15);
        assert_eq!(resumed.total_dedup_skipped, 3);
        assert_eq!(resumed.stage.as_deref(), Some("gp_evolving"));
        let copied_cp = manager
            .db_pool()
            .write_tx(|tx| TaskStore::get_checkpoint_in(tx, resumed.task_id))
            .unwrap();
        assert!(copied_cp.is_some());
    }
}
