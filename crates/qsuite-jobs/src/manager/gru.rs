use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{
    CreateGruMiningRunInput, GruMiningRunRecord as Run, MiningArenaRecord, MiningArenaStatus,
};
use qsuite_factor_types::gru::{
    BuiltinFeatureSet, DedupGateConfig, DevicePreference, GruMineConfig, GruMineEvalConfig,
    GruSearchConfig, GruTrainConfig, GruWalkForwardConfig, QualityGateConfig,
};
use qsuite_research::gru::{self, RunConfig};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Serialize)]
pub struct GruLiveProgress {
    pub trial_index: usize,
    pub stage: String,
    pub done: usize,
    pub total: usize,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fraction: Option<f64>,
    pub updated_at: String,
}

struct LiveProgressClear<'a> {
    manager: &'a JobManager,
    task_id: i64,
}

impl Drop for LiveProgressClear<'_> {
    fn drop(&mut self) {
        self.manager
            .inner
            .gru_live_progress
            .lock()
            .unwrap()
            .remove(&self.task_id);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Train,
    Mine,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartGruRun {
    mode: Mode,
    #[serde(alias = "train_config")]
    gru_config: Option<GruTrainConfig>,
    mine_config: Option<MineInput>,
    factor_set_id: Option<i64>,
    #[serde(alias = "device_preference")]
    device: Option<DevicePreference>,
    name: Option<String>,
    description: Option<String>,
}

fn invalid(e: impl std::fmt::Display) -> JobsError {
    JobsError::Invalid(e.to_string())
}

#[derive(Default, Deserialize)]
struct EvalOptions {
    truncation: Option<f64>,
    decay: Option<usize>,
    booksize: Option<f64>,
    ic_horizon: Option<usize>,
    quantiles: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MineInput {
    #[serde(default)]
    eval: EvalOptions,
    search: GruSearchConfig,
    walk_forward: GruWalkForwardConfig,
    #[serde(default)]
    quality_gate: QualityGateConfig,
    #[serde(default)]
    dedup_gate: DedupGateConfig,
}

impl MineInput {
    fn bind_contract(
        self,
        universe: &str,
        benchmark: &str,
        min_list_days: i32,
        eval: &qsuite_eval::EvalConfig,
    ) -> GruMineConfig {
        let options = self.eval;
        GruMineConfig {
            eval: GruMineEvalConfig {
                start_date: eval.start.to_string(),
                end_date: eval.end.unwrap_or(eval.start).to_string(),
                universe: universe.to_owned(),
                benchmark: Some(benchmark.to_owned()),
                min_list_days,
                neutralize: eval.neutralize,
                exec_price: eval.exec_price,
                truncation: options.truncation.unwrap_or(eval.truncation),
                decay: options.decay.unwrap_or(eval.decay),
                booksize: options.booksize.unwrap_or(eval.booksize),
                ic_horizon: options.ic_horizon.unwrap_or(eval.ic_horizon),
                quantiles: options.quantiles,
            },
            search: self.search,
            walk_forward: self.walk_forward,
            quality_gate: self.quality_gate,
            dedup_gate: self.dedup_gate,
        }
    }
}

fn range_eval_config(range: &MiningArenaRecord) -> Result<qsuite_eval::EvalConfig> {
    let mut eval = qsuite_eval::EvalConfig::new(range.start_date.parse().map_err(invalid)?);
    eval.end = Some(range.end_date.parse().map_err(invalid)?);
    eval.universe = range.universe.parse().map_err(invalid)?;
    eval.benchmark = Some(range.benchmark.parse().map_err(invalid)?);
    eval.neutralize = Some(if range.neutralize == "none" {
        qsuite_eval::NeutralizeMode::None
    } else {
        range.neutralize.parse().map_err(invalid)?
    });
    eval.exec_price = range.exec_price.parse().map_err(invalid)?;
    eval.min_list_days = range.min_list_days;
    Ok(eval)
}

fn normalize_gru_factor_name(raw: Option<String>) -> Result<Option<String>> {
    let Some(trimmed) = raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    qsuite_factor_service::validate_factor_name(trimmed)?;
    Ok(Some(trimmed.to_owned()))
}

impl StartGruRun {
    fn create_in_arena(
        self,
        m: &JobManager,
        arena_target: &str,
        submitted_by: Option<&str>,
    ) -> Result<Run> {
        let name = normalize_gru_factor_name(self.name)?;
        if self.factor_set_id.is_some() {
            return Err(invalid(
                "global range GRU mining cannot specify factor_set_id; use study gru-combines",
            ));
        }
        m.db_pool().write_tx(|tx| {
            let range = FactorService::resolve_mining_arena_in(tx, arena_target)?;
            if range.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining range {:?} is archived and read-only",
                    range.name
                )));
            }
            let mut eval = range_eval_config(&range)?;
            let fixed_end = eval.end;
            let (train, mine, device, trials_total) = match (
                self.mode,
                self.gru_config,
                self.mine_config,
            ) {
                (Mode::Train, config, None) => {
                    let mut config = config.unwrap_or_default();
                    if config.feature_set == BuiltinFeatureSet::None {
                        return Err(invalid(
                            "global range GRU requires a built-in feature_set (not none)",
                        ));
                    }
                    let device = self.device.unwrap_or(config.gru.device);
                    config.gru.device = device;
                    config.validate(0).map_err(invalid)?;
                    (Some(config), None, device, 1)
                }
                (Mode::Mine, None, Some(input)) => {
                    let mut cfg = input.bind_contract(
                        &range.universe,
                        &range.benchmark,
                        range.min_list_days,
                        &eval,
                    );
                    if !cfg.search.extra_factors.is_empty() {
                        return Err(invalid(
                            "global range GRU mining cannot specify extra_factors",
                        ));
                    }
                    if cfg.search.feature_sets.is_empty()
                        || cfg.search.feature_sets.contains(&BuiltinFeatureSet::None)
                    {
                        return Err(invalid(
                            "global range GRU mining requires non-empty feature_sets without none",
                        ));
                    }
                    let device = self.device.unwrap_or(cfg.search.device);
                    cfg.search.device = device;
                    let total = cfg.trial_count().map_err(invalid)?;
                    eval = cfg.eval.to_eval_config().map_err(invalid)?;
                    eval.end = fixed_end;
                    (None, Some(cfg), device, total)
                }
                _ => {
                    return Err(invalid(
                        "train requires gru_config or defaults, mine requires mine_config",
                    ));
                }
            };
            let config = RunConfig {
                eval,
                train,
                mine,
                device,
                extra_factors: Vec::new(),
                factor_set_id: None,
                name,
                description: self.description,
            };
            let raw = toml::to_string(&config).map_err(invalid)?;
            let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
            Ok(FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: Some(range.id),
                    study_id: None,
                    segment_seq: None,
                    trials_total,
                    config_hash: &hash,
                    config_toml: &raw,
                },
                submitted_by,
            )?)
        })
    }

    fn create_in_study_combine(
        self,
        m: &JobManager,
        study_target: &str,
        submitted_by: Option<&str>,
    ) -> Result<Run> {
        let name = normalize_gru_factor_name(self.name)?;
        let factor_set_id = self
            .factor_set_id
            .ok_or_else(|| invalid("study GRU combine requires factor_set_id"))?;
        m.db_pool().write_tx(|tx| {
            let study = FactorService::resolve_study_in(tx, Some(study_target))?;
            if !study.is_phase_active(PhaseKind::FactorCombine) {
                return Err(JobsError::Conflict(
                    "study requires an active factor_combine phase".into(),
                ));
            }
            let segment = study
                .current_segment()
                .ok_or_else(|| invalid("missing segment"))?;
            let mut eval =
                qsuite_eval::EvalConfig::new(segment.start_date.parse().map_err(invalid)?);
            eval.end = segment
                .end_date
                .as_deref()
                .map(str::parse)
                .transpose()
                .map_err(invalid)?;
            eval.universe = study.universe.parse().map_err(invalid)?;
            eval.benchmark = Some(study.benchmark.parse().map_err(invalid)?);
            eval.neutralize = Some(if study.neutralize == "none" {
                qsuite_eval::NeutralizeMode::None
            } else {
                study.neutralize.parse().map_err(invalid)?
            });
            eval.exec_price = study.exec_price.parse().map_err(invalid)?;
            eval.min_list_days = study.min_list_days;
            let extra_factors = FactorService::gru_inputs_in(tx, &study, factor_set_id)?;
            let (train, mine, device, trials_total) =
                match (self.mode, self.gru_config, self.mine_config) {
                    (Mode::Train, config, None) => {
                        let mut config = config.unwrap_or_default();
                        let device = self.device.unwrap_or(config.gru.device);
                        config.gru.device = device;
                        config.validate(extra_factors.len()).map_err(invalid)?;
                        (Some(config), None, device, 1)
                    }
                    (Mode::Mine, None, Some(input)) => {
                        let mut cfg = input.bind_contract(
                            &study.universe,
                            &study.benchmark,
                            study.min_list_days,
                            &eval,
                        );
                        if !cfg.search.extra_factors.is_empty() {
                            return Err(invalid("select GRU channels with factor_set_id"));
                        }
                        cfg.search.extra_factors =
                            extra_factors.iter().map(|f| f.name.clone()).collect();
                        let device = self.device.unwrap_or(cfg.search.device);
                        cfg.search.device = device;
                        let total = cfg.trial_count().map_err(invalid)?;
                        let end = eval.end;
                        eval = cfg.eval.to_eval_config().map_err(invalid)?;
                        eval.end = end;
                        (None, Some(cfg), device, total)
                    }
                    _ => {
                        return Err(invalid(
                            "train requires gru_config or defaults, mine requires mine_config",
                        ));
                    }
                };
            let config = RunConfig {
                eval,
                train,
                mine,
                device,
                extra_factors,
                factor_set_id: Some(factor_set_id),
                name,
                description: self.description,
            };
            let raw = toml::to_string(&config).map_err(invalid)?;
            let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
            Ok(FactorService::create_gru_mining_run_with_submitter_in(
                tx,
                CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(study.current_segment_seq),
                    trials_total,
                    config_hash: &hash,
                    config_toml: &raw,
                },
                submitted_by,
            )?)
        })
    }
}

impl JobManager {
    pub fn gru_live_progress(&self, task_id: i64) -> Option<GruLiveProgress> {
        self.inner
            .gru_live_progress
            .lock()
            .unwrap()
            .get(&task_id)
            .cloned()
    }
    pub async fn start_range_gru_run(
        &self,
        arena_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        self.start_range_gru_run_for_actor(&TaskActor::Admin, arena_target, input)
            .await
    }
    pub async fn start_range_gru_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let run = self
            .blocking(move |m| input.create_in_arena(&m, &arena_target, submitter.as_deref()))
            .await?;
        self.wake_tasks();
        Ok(run)
    }
    pub async fn cancel_range_gru_run(&self, arena_target: String, id: i64) -> Result<Run> {
        self.cancel_range_gru_run_for_actor(&TaskActor::Admin, arena_target, id)
            .await
    }
    pub async fn cancel_range_gru_run_for_actor(
        &self,
        actor: &TaskActor,
        arena_target: String,
        id: i64,
    ) -> Result<Run> {
        let actor = actor.clone();
        self.blocking(move |m| {
            m.cancel_resolved_for_actor(
                &actor,
                None,
                Some(qsuite_storage::tasks::TaskKind::Gru),
                |tx| {
                    let range = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
                    let _run = FactorService::gru_run_in_arena(tx, range.id, id)?;
                    Ok((id, None))
                },
            )?;
            Ok(m.factor_service().get_gru_mining_run(id)?)
        })
        .await
    }
    pub async fn start_study_gru_combine(
        &self,
        study_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        self.start_study_gru_combine_for_actor(&TaskActor::Admin, study_target, input)
            .await
    }
    pub async fn start_study_gru_combine_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        input: StartGruRun,
    ) -> Result<Run> {
        let submitter = actor.submitted_by().map(str::to_owned);
        let run = self
            .blocking(move |m| {
                input.create_in_study_combine(&m, &study_target, submitter.as_deref())
            })
            .await?;
        self.wake_tasks();
        Ok(run)
    }
    pub async fn cancel_study_gru_combine(&self, study_target: String, id: i64) -> Result<Run> {
        self.cancel_study_gru_combine_for_actor(&TaskActor::Admin, study_target, id)
            .await
    }
    pub async fn cancel_study_gru_combine_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        id: i64,
    ) -> Result<Run> {
        let actor = actor.clone();
        self.blocking(move |m| {
            m.cancel_resolved_for_actor(
                &actor,
                None,
                Some(qsuite_storage::tasks::TaskKind::Gru),
                |tx| {
                    let study = FactorService::resolve_study_in(tx, Some(&study_target))?;
                    let _run = FactorService::gru_run_in(tx, study.id, id)?;
                    Ok((id, Some(study.id)))
                },
            )?;
            Ok(m.factor_service().get_gru_mining_run(id)?)
        })
        .await
    }

    pub(super) async fn run_gru(
        &self,
        id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let cancel_source = qsuite_worker_proto::CancelSource::new();
        let stop = cancel_source.flag_arc();
        let drain = Arc::new(AtomicBool::new(false));
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let rx = cancel_source.subscribe();
        let _clear = LiveProgressClear {
            manager: self,
            task_id: id,
        };
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            let shutdown_flag = shutdown_flag.clone();
            let run_epoch = ctx.task.run_epoch;
            let db_pool = self.db_pool().clone();
            move |m| {
                let mut last_stage: Option<String> = None;
                let mut last_write: Option<std::time::Instant> = None;
                let mut on_progress = |ev: gru::GruProgressEvent| {
                    let stage_changed = last_stage.as_deref() != Some(ev.stage.as_str());
                    let throttle_due =
                        last_write.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(1));
                    m.inner.gru_live_progress.lock().unwrap().insert(
                        id,
                        GruLiveProgress {
                            trial_index: ev.trial_index,
                            stage: ev.stage.clone(),
                            done: ev.done,
                            total: ev.total,
                            detail: ev.detail,
                            fraction: ev.fraction,
                            updated_at: super::timestamp(chrono::Utc::now()),
                        },
                    );
                    if stage_changed || throttle_due {
                        let _ = db_pool.write_tx(|tx| {
                            tx.execute(
                                "UPDATE tasks
                                 SET stage = ?1, updated_at = ?2
                                 WHERE task_id = ?3
                                   AND run_epoch = ?4
                                   AND status = 'running'",
                                rusqlite::params![
                                    ev.stage,
                                    super::timestamp(chrono::Utc::now()),
                                    id,
                                    run_epoch
                                ],
                            )?;
                            Ok::<_, rusqlite::Error>(())
                        });
                        last_stage = Some(ev.stage);
                        last_write = Some(std::time::Instant::now());
                    }
                };
                m.with_backend(WorkloadId::GruRun(id), rx, drain, None, |backend| {
                    gru::execute_with_progress(
                        &m.factor_service(),
                        id,
                        backend,
                        &m.layout().blobs_dir(),
                        &stop,
                        Some(&shutdown_flag),
                        Some(&mut on_progress),
                    )?;
                    Ok(())
                })
            }
        });
        tokio::pin!(work);
        tokio::select! {
            result = &mut work => result,
            _ = control_requested(&mut control) => {
                cancel_source.cancel();
                let _ = work.await;
                Ok(())
            }
            _ = shutdown_requested(shutdown) => {
                shutdown_flag.store(true, Ordering::Release);
                drain.store(true, Ordering::Release);
                cancel_source.cancel();
                self.inner.cluster.changed();
                let _ = work.await;
                Ok(())
            }
        }
    }
}
