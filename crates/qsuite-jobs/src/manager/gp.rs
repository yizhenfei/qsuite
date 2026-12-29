use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{
    CreateGpMiningRunInput, GpMiningRunDetail, GpMiningRunRecord, MiningArenaStatus,
};
use qsuite_factor_types::gp::{GpLiveProgress, GpMineConfig};
use qsuite_research::gp::{self, GpRunOutcome};
use qsuite_storage::tasks::{TaskCheckpoint, TaskStore};
use serde_json::value::RawValue;
use std::sync::atomic::{AtomicBool, Ordering};

struct GpLiveProgressClear<'a> {
    manager: &'a TaskManager,
    task_id: i64,
}

impl Drop for GpLiveProgressClear<'_> {
    fn drop(&mut self) {
        self.manager
            .inner
            .gp_live_progress
            .lock()
            .unwrap()
            .remove(&self.task_id);
    }
}

#[derive(Debug, Clone, Default)]
pub struct StartGpRun {
    pub name: Option<String>,
    pub config: GpMineConfig,
    pub explicit_quality_gate: qsuite_factor_types::gate::QualityGateExplicit,
    pub explicit_fitness_min_ic_periods: bool,
}

impl<'de> Deserialize<'de> for StartGpRun {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::from_json(raw.get().as_bytes()).map_err(serde::de::Error::custom)
    }
}

impl StartGpRun {
    /// Keep the field path available to HTTP callers, including nested GP options.
    pub fn from_json(
        bytes: &[u8],
    ) -> std::result::Result<Self, serde_path_to_error::Error<serde_json::Error>> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(default)]
            name: Option<String>,
            config: GpMineConfig,
        }
        // Decode the original tokens first. Value can fold duplicate fields and
        // reinterpret a literal object as a number under arbitrary_precision.
        let mut input = serde_json::Deserializer::from_slice(bytes);
        let wire: Wire = serde_path_to_error::deserialize(&mut input)?;
        input.end().map_err(|error| {
            serde_path_to_error::Error::new(serde_path_to_error::Track::new().path(), error)
        })?;
        // Only inspect presence after validation. Even explicit defaults must
        // survive the arena's horizon adjustment.
        #[derive(Deserialize)]
        struct Fields {
            config: ConfigFields,
        }
        #[derive(Deserialize)]
        struct ConfigFields {
            // Serde also accepts positional arrays for derived structs. Require
            // a map so [null] cannot silently become an empty style gate.
            #[serde(default, rename = "style_gate")]
            _style_gate: serde_json::Map<String, serde_json::Value>,
            quality_gate: Option<serde_json::Value>,
            fitness: Option<serde_json::Value>,
        }
        let fields: Fields =
            serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_slice(bytes))?;
        let explicit_quality_gate =
            quality_gate_explicit_from_json(fields.config.quality_gate.as_ref());
        let explicit_fitness_min_ic_periods = fields
            .config
            .fitness
            .as_ref()
            .and_then(|f| f.get("min_ic_periods"))
            .is_some_and(|v| !v.is_null());
        Ok(Self {
            name: wire.name,
            config: wire.config,
            explicit_quality_gate,
            explicit_fitness_min_ic_periods,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct GpMiningRunDetailResponse {
    #[serde(flatten)]
    pub detail: GpMiningRunDetail,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_progress: Option<GpLiveProgress>,
}

pub(super) fn validate_gp_checkpoint(
    db: &rusqlite::Connection,
    task_id: i64,
    cp: &TaskCheckpoint,
) -> Result<()> {
    let run = FactorService::get_gp_mining_run_in(db, task_id)?;
    let invalid = || JobsError::Invalid("incompatible or corrupt GP checkpoint".into());
    if cp.task_id != task_id || usize::try_from(run.progress_done) != Ok(run.generations_completed)
    {
        return Err(invalid());
    }
    if run.generations_completed == 0
        && (run.total_evaluated != 0
            || run.hall_of_fame_size != 0
            || run.total_accepted != 0
            || db
                .prepare(
                    "SELECT 1 FROM gp_generation_stats WHERE run_id=?1
                 UNION ALL SELECT 1 FROM gp_mining_elites WHERE run_id=?1",
                )?
                .exists([task_id])?)
    {
        return Err(invalid());
    }
    // Binding the first market snapshot can precede the first generation.
    // This input cursor is the only valid alternative to a full engine state.
    let Ok(state) = serde_json::from_str::<gp::GpCheckpointState>(&cp.cursor_json) else {
        if cp.commit_seq == 1
            && cp.snapshot_ref.is_some()
            && run.generations_completed == 0
            && serde_json::from_str::<serde_json::Value>(&cp.cursor_json)?
                == serde_json::json!({
                    "config_hash": run.config_hash,
                    "generations_total": run.generations_total,
                    "population_size": run.population_size,
                })
        {
            return Ok(());
        }
        return Err(invalid());
    };
    if state.generation != run.generations_completed
        || state.generation > run.generations_total
        || state.rng_seed != run.rng_seed
        || state.total_evaluated != run.total_evaluated
        || state.finished != (state.generation == run.generations_total)
    {
        return Err(invalid());
    }
    // Older writers used the generation as the commit sequence. Only a
    // pre-evaluation population with no committed results can have sequence 0.
    if state.generation == 0 {
        if state.total_dedup_skipped != state.pending_dedup_skipped
            || !state.hall_of_fame.entries.is_empty()
            || state.pending_population.is_empty()
            || state.pending_population.len() > run.population_size
            || state
                .pending_population
                .iter()
                .any(|ind| ind.generation_found != 0)
            || !state.initial_hashes_match_population()
        {
            return Err(invalid());
        }
    } else if cp.commit_seq == 0 {
        return Err(invalid());
    }
    Ok(())
}

impl TaskManager {
    pub fn gp_live_progress(&self, task_id: i64) -> Option<GpLiveProgress> {
        self.inner
            .gp_live_progress
            .lock()
            .unwrap()
            .get(&task_id)
            .cloned()
    }

    pub async fn start_range_gp_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        body: StartGpRun,
    ) -> Result<GpMiningRunRecord> {
        let actor = actor.clone();
        body.config.validate().map_err(JobsError::Invalid)?;
        let run = self
            .blocking(move |m| {
                m.db_pool().write_tx(|tx| {
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                    if range.market != "cn_a" {
                        return Err(JobsError::Invalid(
                            "GP mining currently supports cn_a mining ranges only".into(),
                        ));
                    }
                    let mut gp_config = body.config;
                    range.tighten_gp_config_with_explicit(
                        &mut gp_config,
                        body.explicit_quality_gate,
                        body.explicit_fitness_min_ic_periods,
                    );
                    gp_config.validate().map_err(JobsError::Invalid)?;
                    gp_config
                        .style_gate
                        .validate_for_market(qsuite_core::MarketDomain::CnA, &range.universe)
                        .map_err(JobsError::Invalid)?;
                    if range.status != MiningArenaStatus::Active {
                        return Err(JobsError::Conflict(format!(
                            "mining range {:?} is archived and read-only",
                            range.name
                        )));
                    }
                    let name = body
                        .name
                        .as_deref()
                        .unwrap_or(gp_config.name.as_str())
                        .trim();
                    Ok(FactorService::create_gp_mining_run_in(
                        tx,
                        CreateGpMiningRunInput {
                            mining_arena_id: range.id,
                            name,
                            config: &gp_config,
                            submitted_by: actor.submitted_by(),
                        },
                    )?)
                })
            })
            .await?;
        self.wake_tasks();
        Ok(run)
    }

    pub async fn list_gp_runs(
        &self,
        arena_target: Option<String>,
        market: Option<qsuite_core::MarketDomain>,
        status: Option<String>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<GpMiningRunRecord>> {
        self.blocking(move |m| {
            let store = m.factor_service();
            let arena_id = match arena_target {
                Some(t) => Some(store.get_mining_arena(&t)?.arena.id),
                None => None,
            };
            Ok(store.list_gp_mining_runs(arena_id, market, status.as_deref(), limit, offset)?)
        })
        .await
    }

    pub async fn get_gp_run_detail(
        &self,
        arena_target: Option<String>,
        run_id: i64,
    ) -> Result<GpMiningRunDetailResponse> {
        let live_progress = self.gp_live_progress(run_id);
        let detail = self
            .blocking(move |m| {
                let store = m.factor_service();
                let expected = match arena_target {
                    Some(t) => Some(store.get_mining_arena(&t)?.arena.id),
                    None => None,
                };
                Ok(store.get_gp_mining_run_detail(run_id, expected)?)
            })
            .await?;
        Ok(GpMiningRunDetailResponse {
            detail,
            live_progress,
        })
    }

    pub async fn pause_range_gp_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        run_id: i64,
    ) -> Result<GpMiningRunRecord> {
        let actor = actor.clone();
        let rec = self
            .blocking(move |m| {
                let (task, version) = m.db_pool().write_tx(|tx| {
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                    let run = FactorService::get_gp_mining_run_in(tx, run_id)?;
                    if run.mining_arena_id != range.id {
                        return Err(JobsError::NotFound("gp_mining_run"));
                    }
                    let task =
                        TaskStore::get_task_in(tx, run_id)?.ok_or(JobsError::NotFound("task"))?;
                    if !actor.is_admin()
                        && !actor.can_cancel_task(task.kind, task.submitted_by.as_deref())
                    {
                        return Err(JobsError::Forbidden("cannot pause this GP task".into()));
                    }
                    Ok((task.clone(), task.state_version))
                })?;
                let _ = task;
                m.task_command_for(
                    &TaskActor::Admin,
                    run_id,
                    "pause",
                    &serde_json::json!({ "expected_state_version": version }),
                )?;
                Ok(m.factor_service()
                    .get_gp_mining_run_detail(run_id, None)?
                    .run)
            })
            .await?;
        self.wake_tasks();
        Ok(rec)
    }

    pub async fn resume_range_gp_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        run_id: i64,
    ) -> Result<GpMiningRunRecord> {
        let actor = actor.clone();
        let rec = self
            .blocking(move |m| {
                let (status, version, has_checkpoint) = m.db_pool().write_tx(|tx| {
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                    let run = FactorService::get_gp_mining_run_in(tx, run_id)?;
                    if run.mining_arena_id != range.id {
                        return Err(JobsError::NotFound("gp_mining_run"));
                    }
                    let task =
                        TaskStore::get_task_in(tx, run_id)?.ok_or(JobsError::NotFound("task"))?;
                    if !actor.is_admin()
                        && !actor.can_cancel_task(task.kind, task.submitted_by.as_deref())
                    {
                        return Err(JobsError::Forbidden("cannot resume this GP task".into()));
                    }
                    let has_cp = TaskStore::get_checkpoint_in(tx, run_id)?.is_some();
                    Ok((task.status, task.state_version, has_cp))
                })?;
                if status == qsuite_storage::tasks::TaskStatus::Failed && has_checkpoint {
                    let (_rec, resumed_run) = m.retry_for_actor_with_snapshot(
                        &actor,
                        run_id,
                        &format!("gp-resume-{run_id}-v{version}"),
                        Some(version),
                        |conn, rec| Ok(FactorService::get_gp_mining_run_in(conn, rec.task_id)?),
                    )?;
                    return Ok(resumed_run);
                }
                m.task_command_for(
                    &TaskActor::Admin,
                    run_id,
                    "resume",
                    &serde_json::json!({ "expected_state_version": version }),
                )?;
                Ok(m.factor_service()
                    .get_gp_mining_run_detail(run_id, None)?
                    .run)
            })
            .await?;
        self.wake_tasks();
        Ok(rec)
    }

    pub async fn cancel_range_gp_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        run_id: i64,
    ) -> Result<GpMiningRunRecord> {
        let actor = actor.clone();
        let rec = self
            .blocking(move |m| {
                m.cancel_resolved_for_actor(
                    &actor,
                    None,
                    Some(qsuite_storage::tasks::TaskKind::Gp),
                    |tx| {
                        let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                        let run = FactorService::get_gp_mining_run_in(tx, run_id)?;
                        if run.mining_arena_id != range.id {
                            return Err(JobsError::NotFound("gp_mining_run"));
                        }
                        Ok((run_id, None))
                    },
                )?;
                Ok(m.factor_service()
                    .get_gp_mining_run_detail(run_id, None)?
                    .run)
            })
            .await?;
        self.wake_tasks();
        Ok(rec)
    }

    pub(super) async fn run_gp(
        &self,
        id: i64,
        ctx: &tasks::TaskContext,
        checkpoint: Option<TaskCheckpoint>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<GpRunOutcome> {
        let cancel_source = qsuite_worker_proto::CancelSource::new();
        let stop = cancel_source.flag_arc();
        let pause = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let rx = cancel_source.subscribe();
        let _clear = GpLiveProgressClear {
            manager: self,
            task_id: id,
        };
        let mut control = ctx.control_signal();
        let ckpt_json = checkpoint.as_ref().map(|c| c.cursor_json.clone());
        let run_epoch = ctx.task.run_epoch;
        let db_pool = self.db_pool().clone();
        let work = self.blocking({
            let stop = stop.clone();
            let pause = pause.clone();
            let drain = drain.clone();
            let ckpt_json = ckpt_json.clone();
            move |m| {
                let mut last_stage: Option<String> = None;
                let mut on_progress = |ev: GpLiveProgress| {
                    let stage_str = ev.stage.as_str().to_owned();
                    let changed = last_stage.as_deref() != Some(stage_str.as_str());
                    m.inner.gp_live_progress.lock().unwrap().insert(id, ev);
                    if changed {
                        let _ = db_pool.write_tx(|tx| {
                            tx.execute(
                                "UPDATE tasks SET stage = ?1, updated_at = ?2
                                 WHERE task_id = ?3 AND run_epoch = ?4 AND status = 'running'",
                                rusqlite::params![
                                    stage_str,
                                    timestamp(Utc::now()),
                                    id,
                                    run_epoch
                                ],
                            )?;
                            Ok::<_, rusqlite::Error>(())
                        });
                        last_stage = Some(stage_str);
                    }
                };
                let on_checkpoint = |state: &gp::GpCheckpointState| {
                    let cursor = serde_json::to_string(state)
                        .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
                    let now_str = timestamp(Utc::now());
                    // A seeded population is a real checkpoint before generation one.
                    // A snapshot pin may already occupy the first sequence number.
                    db_pool
                        .write_tx(|tx| {
                            tx.execute(
                                "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
                                 VALUES(?1, 1, 1, ?2, ?3)
                                 ON CONFLICT(task_id) DO UPDATE SET
                                     commit_seq = task_checkpoints.commit_seq + 1,
                                     cursor_json = excluded.cursor_json,
                                     updated_at = excluded.updated_at
                                 WHERE task_checkpoints.commit_seq = 0
                                    OR task_checkpoints.cursor_json <> excluded.cursor_json",
                                rusqlite::params![id, cursor, now_str],
                            )?;
                            Ok::<_, rusqlite::Error>(())
                        })
                        .map_err(|e| FactorServiceError::Storage(e.to_string()))
                };
                m.with_backend(WorkloadId::GpRun(id), rx, drain, None, |backend| {
                    Ok(gp::execute_gp_run(
                        &m.factor_service(),
                        id,
                        backend,
                        &m.layout().blobs_dir(),
                        ckpt_json.as_deref(),
                        &stop,
                        &pause,
                        on_checkpoint,
                        Some(&mut on_progress),
                    )?)
                })
            }
        });
        tokio::pin!(work);
        loop {
            // Pause takes effect between generations. An admitted batch may still
            // be waiting for a worker, so keep listening for cancel and shutdown.
            match *control.borrow_and_update() {
                tasks::ControlSignal::Run => {}
                tasks::ControlSignal::Pause => pause.store(true, Ordering::Release),
                tasks::ControlSignal::Cancel => break,
            }
            tokio::select! {
                result = &mut work => {
                    return if pause.load(Ordering::Acquire) {
                        Ok(GpRunOutcome::Paused)
                    } else {
                        result
                    };
                }
                changed = control.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                _ = shutdown_requested(shutdown), if !drain.load(Ordering::Acquire) => {
                    pause.store(true, Ordering::Release);
                    drain.store(true, Ordering::Release);
                    self.inner.cluster.changed();
                }
            }
        }
        cancel_source.cancel();
        let _ = work.await;
        Ok(GpRunOutcome::Cancelled)
    }
}

pub fn gp_status_filter_valid(status: &str) -> bool {
    matches!(
        status,
        "queued"
            | "running"
            | "pausing"
            | "paused"
            | "cancelling"
            | "cancelled"
            | "completed"
            | "failed"
    )
}
